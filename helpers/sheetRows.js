// Đọc đúng các dòng cần dùng thay vì đọc cả sheet lớn (Don_hang, Don_hang_PVC_ct...).
//
// Cách cũ: đọc cả vùng (ví dụ "Don_hang!A1000:BJ" ~ hàng nghìn dòng × 62 cột), bỏ dòng đầu của vùng,
// rồi find/filter theo mã đơn.
// Cách mới: đọc 1–2 cột mã để biết dòng nào khớp, sau đó chỉ đọc đúng các dòng đó.
//
// Kết quả GIỐNG HỆT cách cũ:
//   - cùng vùng bắt đầu và cùng việc bỏ dòng đầu của vùng (như rows.slice(1) trong code cũ),
//   - cùng thứ tự ưu tiên khi tìm, cùng so sánh "===" trên giá trị hiển thị,
//   - mỗi dòng trả về là đúng mảng giá trị như khi đọc cả vùng.
// Chốt an toàn: nếu dữ liệu thay đổi giữa 2 lần đọc (dòng bị chèn/xóa) hoặc dòng của đơn nằm rải quá xa
// nhau, tự quay về cách cũ (đọc cả vùng).

const colToNum = (col) => col.split('').reduce((n, ch) => n * 26 + (ch.charCodeAt(0) - 64), 0);

// "Don_hang!A1000:BJ" -> { sheet: 'Don_hang', startRow: 1000, lastCol: 'BJ' }
function parseRange(range) {
    const m = /^(.+)!A(\d+):([A-Z]+)$/.exec(range);
    if (!m) throw new Error(`sheetRows: vùng không hợp lệ "${range}" (cần dạng Sheet!A<dòng>:<cột cuối>)`);
    return { sheet: m[1], startRow: Number(m[2]), lastCol: m[3] };
}

async function getValues(sheets, spreadsheetId, range) {
    const res = await sheets.spreadsheets.values.get({ spreadsheetId, range });
    return res.data.values || [];
}

// Đọc nhiều vùng trong 1 lần gọi API (1 vùng thì dùng values.get).
// majorDimension 'COLUMNS' dùng cho cột mã: ô trống ở giữa cột luôn được giữ chỗ ("") nên vị trí
// trong mảng = đúng số dòng trên sheet (không lệch khi sheet có dòng trống).
async function readRanges(sheets, spreadsheetId, ranges, majorDimension) {
    const dim = majorDimension ? { majorDimension } : {};
    if (ranges.length === 1) {
        const res = await sheets.spreadsheets.values.get({ spreadsheetId, range: ranges[0], ...dim });
        return [res.data.values || []];
    }
    const res = await sheets.spreadsheets.values.batchGet({ spreadsheetId, ranges, ...dim });
    return (res.data.valueRanges || []).map(v => v.values || []);
}
// Cột (COLUMNS) -> "dòng" chỉ gồm các cột mã: keyRows[i][j] = giá trị cột mã thứ j ở dòng startRow + i
function columnsToRows(cols, nCols) {
    const len = Math.max(0, ...cols.map(c => c.length));
    return Array.from({ length: len }, (_, i) => Array.from({ length: nCols }, (_, j) => (cols[j] || [])[i] ?? ''));
}

// Vị trí dòng khớp trong mảng rows (đã bỏ dòng đầu vùng), so trên các chỉ số cột idxs.
//   'priority': tìm hết theo cột thứ nhất, không có mới tìm cột tiếp theo
//               = data.find(r => r[F] === v) || data.find(r => r[G] === v)
//   'any':      dòng đầu tiên có một trong các cột khớp
//               = data.find(r => r[F] === v || r[G] === v)
function matchIndex(rows, idxs, value, mode) {
    if (mode === 'any') return rows.findIndex(r => idxs.some(i => r[i] === value));
    for (const i of idxs) {
        const k = rows.findIndex(r => r[i] === value);
        if (k !== -1) return k;
    }
    return -1;
}

// Cách cũ (dùng khi cần quay về): đọc cả vùng rồi tìm / lọc
async function legacyFindRow(sheets, spreadsheetId, range, keys, value, mode) {
    const data = (await getValues(sheets, spreadsheetId, range)).slice(1);
    const i = matchIndex(data, keys.map(c => colToNum(c) - 1), value, mode);
    return i === -1 ? undefined : data[i];
}
async function legacyFilterRows(sheets, spreadsheetId, range, key, value) {
    const k = colToNum(key) - 1;
    return (await getValues(sheets, spreadsheetId, range)).slice(1).filter(r => r[k] === value);
}

// ---------------------------------------------------------------------------
// Mỗi lần tìm/lọc là 1 "kế hoạch" 2 bước: (1) đọc cột mã -> biết dòng nào cần, (2) đọc đúng các dòng đó.
// Nhiều kế hoạch chạy chung thì mỗi bước gộp thành 1 lần gọi API.
// ---------------------------------------------------------------------------
function findPlan({ range, keys, value, mode = 'priority' }) {
    const { sheet, startRow, lastCol } = parseRange(range);
    const nums = keys.map(colToNum);
    const k0 = Math.min(...nums), kN = Math.max(...nums);
    const p = { sheet, legacy: (s, id) => legacyFindRow(s, id, range, keys, value, mode), result: undefined, rowRange: null, ok: true, desc: 'không có' };
    // Mã rỗng / không phải chuỗi, cột mã không liền nhau hoặc nằm ngoài vùng: dùng cách cũ cho chắc
    if (typeof value !== 'string' || value === '' || kN - k0 + 1 !== keys.length || kN > colToNum(lastCol)) { p.useLegacy = true; return p; }
    p.keyRange = `${sheet}!${keys[nums.indexOf(k0)]}${startRow}:${keys[nums.indexOf(kN)]}`;
    let keyRow;
    p.onKeys = (cols) => {
        const keyRows = columnsToRows(cols, kN - k0 + 1).slice(1);
        const i = matchIndex(keyRows, nums.map(n => n - k0), value, mode);
        if (i === -1) return; // không tìm thấy -> undefined như data.find()
        keyRow = keyRows[i];
        const rowNum = startRow + 1 + i;
        p.rowRange = `${sheet}!A${rowNum}:${lastCol}${rowNum}`;
        p.desc = `dòng ${rowNum}`;
    };
    p.onRows = (values) => {
        const row = values[0] || [];
        // Kiểm tra lại: dòng đọc được phải đúng là dòng đã khớp ở cột mã
        p.ok = nums.every(n => (row[n - 1] ?? '') === (keyRow[n - k0] ?? ''));
        p.result = row;
    };
    return p;
}

function filterPlan({ range, key, value, maxSpan = 3000 }) {
    const { sheet, startRow, lastCol } = parseRange(range);
    const k = colToNum(key) - 1;
    const p = { sheet, legacy: (s, id) => legacyFilterRows(s, id, range, key, value), result: [], rowRange: null, ok: true, desc: '0 dòng' };
    if (typeof value !== 'string' || value === '' || k + 1 > colToNum(lastCol)) { p.useLegacy = true; return p; }
    p.keyRange = `${sheet}!${key}${startRow}:${key}`;
    let hits = [];
    p.onKeys = (cols) => {
        const keyRows = columnsToRows(cols, 1).slice(1);
        hits = [];
        keyRows.forEach((r, i) => { if (r[0] === value) hits.push(i); });
        if (!hits.length) return;
        const first = startRow + 1 + hits[0], last = startRow + 1 + hits[hits.length - 1];
        // Các dòng của đơn nằm rải quá xa nhau: đọc cả vùng như cũ
        if (last - first + 1 > maxSpan) { p.useLegacy = true; return; }
        p.rowRange = `${sheet}!A${first}:${lastCol}${last}`;
        p.desc = `${hits.length} dòng`;
    };
    p.onRows = (values) => {
        const out = values.filter(r => r[k] === value);
        // Kiểm tra lại: đủ đúng số dòng đã thấy ở cột mã
        p.ok = out.length === hits.length;
        p.result = out;
    };
    return p;
}

async function runPlans(sheets, spreadsheetId, plans, label) {
    const t0 = Date.now();
    // Bước 1: đọc các cột mã (1 lần gọi)
    const live = plans.filter(p => !p.useLegacy);
    if (live.length) {
        const cols = await readRanges(sheets, spreadsheetId, live.map(p => p.keyRange), 'COLUMNS');
        live.forEach((p, j) => p.onKeys(cols[j]));
    }
    // Bước 2: đọc đúng các dòng cần (1 lần gọi)
    const need = live.filter(p => !p.useLegacy && p.rowRange);
    if (need.length) {
        const rows = await readRanges(sheets, spreadsheetId, need.map(p => p.rowRange));
        need.forEach((p, j) => p.onRows(rows[j]));
    }
    // Phần nào không chắc chắn thì đọc lại theo cách cũ
    const out = [];
    for (const p of plans) {
        if (!p.useLegacy && !p.ok) console.warn(`⚠️ sheetRows: ${p.sheet} thay đổi trong lúc đọc mã ${label}, đọc lại cả vùng.`);
        out.push(p.useLegacy || !p.ok ? await p.legacy(sheets, spreadsheetId) : p.result);
    }
    console.log(`⏱️ Đọc ${plans.map(p => `${p.sheet} ${p.useLegacy ? 'cả vùng' : p.desc}`).join(' + ')} (mã ${label}): ${Date.now() - t0}ms`);
    return out;
}

/**
 * Tìm 1 dòng theo mã. Thay cho:
 *   const data = (await get(range)).values.slice(1);
 *   const row = data.find(r => r[F] === value) || data.find(r => r[G] === value);
 * @param {object} o
 * @param {string} o.range   vùng gốc của code cũ, ví dụ "Don_hang!A1000:BJ"
 * @param {string[]} o.keys  cột mã theo thứ tự ưu tiên, phải liền nhau, ví dụ ["F", "G"]
 * @param {string} o.value   mã cần tìm
 * @param {'priority'|'any'} [o.mode]
 * @returns {Promise<string[]|undefined>} dòng tìm được (undefined nếu không có), giống data.find()
 */
export async function findRow(sheets, spreadsheetId, o) {
    return (await runPlans(sheets, spreadsheetId, [findPlan(o)], o.value))[0];
}

/**
 * Lọc các dòng theo mã. Thay cho:
 *   (await get(range)).values.slice(1).filter(r => r[key] === value)
 * @param {object} o
 * @param {string} o.range  vùng gốc của code cũ, ví dụ "Don_hang_PVC_ct!A3000:AC"
 * @param {string} o.key    cột mã, ví dụ "B"
 * @param {string} o.value  mã cần lọc
 * @param {number} [o.maxSpan] nếu các dòng khớp trải rộng hơn số dòng này thì đọc cả vùng như cũ
 * @returns {Promise<string[][]>} các dòng khớp theo đúng thứ tự trên sheet
 */
export async function filterRows(sheets, spreadsheetId, o) {
    return (await runPlans(sheets, spreadsheetId, [filterPlan(o)], o.value))[0];
}

/**
 * Tìm dòng đơn + lọc các dòng chi tiết của đơn, gộp lại chỉ 2 lần gọi API.
 * = { row: findRow(order), rows: filterRows(detail) }
 */
export async function findRowWithDetails(sheets, spreadsheetId, order, detail) {
    const [row, rows] = await runPlans(sheets, spreadsheetId, [findPlan(order), filterPlan(detail)], order.value);
    return { row, rows };
}

// Cho kiểm thử
export const _internal = { colToNum, parseRange, matchIndex, columnsToRows, legacyFindRow, legacyFilterRows };
