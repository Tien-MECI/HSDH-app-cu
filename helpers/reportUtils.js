// helpers/reportUtils.js
// Tiện ích dùng chung cho các báo cáo quản trị (báo cáo kinh doanh, báo cáo KPI phòng kinh doanh):
// chuẩn hoá dữ liệu Google Sheets, kỳ báo cáo, định dạng số và sheet Excel dạng bảng.

import { fitSheetForPrint } from './excelPrint.js';

// ---------------------------------------------------------------------------
// Chuẩn hoá giá trị
// ---------------------------------------------------------------------------
export const norm = (v) => (v === null || v === undefined ? '' : String(v)).normalize('NFC').trim().replace(/\s+/g, ' ').toLowerCase();
export const str = (v) => (v === null || v === undefined ? '' : String(v)).normalize('NFC').trim();
// Bỏ dấu tiếng Việt – dùng để so khớp tên chỉ tiêu, kênh, kết quả... nhập tự do
export const plain = (v) => norm(v).normalize('NFD').replace(/[̀-ͯ]/g, '').replace(/đ/g, 'd');

export function toNumber(v) {
    if (typeof v === 'number') return Number.isFinite(v) ? v : 0;
    if (v === null || v === undefined) return 0;
    let s = String(v).replace(/[^\d,.\-]/g, '');
    if (!s) return 0;
    const lastDot = s.lastIndexOf('.');
    const lastComma = s.lastIndexOf(',');
    if (lastDot >= 0 && lastComma >= 0) {
        s = lastComma > lastDot ? s.replace(/\./g, '').replace(',', '.') : s.replace(/,/g, '');
    } else if (lastComma >= 0) {
        s = /^-?\d{1,3}(,\d{3})+$/.test(s) ? s.replace(/,/g, '') : s.replace(',', '.');
    } else if (lastDot >= 0 && /^-?\d{1,3}(\.\d{3})+$/.test(s)) {
        s = s.replace(/\./g, '');
    }
    const n = parseFloat(s);
    return Number.isFinite(n) ? n : 0;
}

const SERIAL_EPOCH = Date.UTC(1899, 11, 30);
// Trả về ngày (00:00 giờ địa phương) – chấp nhận serial Google Sheets, dd/mm/yyyy, yyyy-mm-dd
export function toDate(v) {
    if (v === null || v === undefined || v === '') return null;
    if (typeof v === 'number') {
        if (v < 1 || v > 2958465) return null;
        const d = new Date(SERIAL_EPOCH + Math.round(v * 86400000));
        return new Date(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate());
    }
    const s = String(v).trim();
    let m = s.match(/^(\d{1,2})[/\-.](\d{1,2})[/\-.](\d{4})/);
    if (m) return new Date(+m[3], +m[2] - 1, +m[1]);
    m = s.match(/^(\d{4})-(\d{1,2})-(\d{1,2})/);
    if (m) return new Date(+m[1], +m[2] - 1, +m[3]);
    return null;
}

// Ngày + giờ (giữ phần giờ) – dùng cho các mốc thời gian tính bằng phút
export function toDateTime(v) {
    if (v === null || v === undefined || v === '') return null;
    if (typeof v === 'number') {
        if (v < 1 || v > 2958465) return null;
        const d = new Date(SERIAL_EPOCH + Math.round(v * 86400000));
        return new Date(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), d.getUTCHours(), d.getUTCMinutes(), d.getUTCSeconds());
    }
    const s = String(v).trim();
    let m = s.match(/^(\d{1,2})[/\-.](\d{1,2})[/\-.](\d{4})(?:[ T](\d{1,2}):(\d{2})(?::(\d{2}))?)?/);
    if (m) return new Date(+m[3], +m[2] - 1, +m[1], +(m[4] || 0), +(m[5] || 0), +(m[6] || 0));
    m = s.match(/^(\d{4})-(\d{1,2})-(\d{1,2})(?:[ T](\d{1,2}):(\d{2})(?::(\d{2}))?)?/);
    if (m) return new Date(+m[1], +m[2] - 1, +m[3], +(m[4] || 0), +(m[5] || 0), +(m[6] || 0));
    return null;
}

export const dateOnly = (d) => (d ? new Date(d.getFullYear(), d.getMonth(), d.getDate()) : null);
export const addDays = (d, n) => new Date(d.getFullYear(), d.getMonth(), d.getDate() + n);
export const dayDiff = (a, b) => Math.round((b - a) / 86400000);
export const inRange = (d, s, e) => !!d && d >= s && d <= e;
export const minDate = (a, b) => (a < b ? a : b);
export const fmtDate = (d) => (d ? `${String(d.getDate()).padStart(2, '0')}/${String(d.getMonth() + 1).padStart(2, '0')}/${d.getFullYear()}` : '');

export function todayVN() {
    const s = new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Ho_Chi_Minh', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
    const [y, m, d] = s.split('-').map(Number);
    return new Date(y, m - 1, d);
}

export const pctChange = (cur, base) => (base > 0 ? (cur - base) / base : null);
export const ratio = (a, b) => (b > 0 ? a / b : null);

// ---------------------------------------------------------------------------
// Định dạng hiển thị
// ---------------------------------------------------------------------------
export function fmtMoney(v) {
    return Math.round(v || 0).toLocaleString('vi-VN');
}
export function fmtMoneyShort(v) {
    const a = Math.abs(v || 0);
    if (a >= 1e9) return `${(v / 1e9).toLocaleString('vi-VN', { maximumFractionDigits: 2 })} tỷ`;
    if (a >= 1e6) return `${(v / 1e6).toLocaleString('vi-VN', { maximumFractionDigits: 1 })} tr`;
    return `${fmtMoney(v)} đ`;
}
export function fmtPct(r, digits = 0) {
    if (r === null || r === undefined || !Number.isFinite(r)) return '–';
    return `${(r * 100).toLocaleString('vi-VN', { maximumFractionDigits: digits, minimumFractionDigits: 0 })}%`;
}
export function fmtDelta(r) {
    if (r === null || r === undefined || !Number.isFinite(r)) return '–';
    const sign = r > 0 ? '+' : r < 0 ? '−' : '±';
    return `${sign}${(Math.abs(r) * 100).toLocaleString('vi-VN', { maximumFractionDigits: 0 })}%`;
}
export function fmtNum(v, digits = 0) {
    if (v === null || v === undefined || !Number.isFinite(v)) return '–';
    return v.toLocaleString('vi-VN', { maximumFractionDigits: digits });
}

// ---------------------------------------------------------------------------
// Năm tài chính (kỳ kế toán năm) của công ty: 01/04 năm N → 31/03 năm N+1.
// Gọi theo năm bắt đầu: "Năm tài chính 2026–2027" = 01/04/2026 – 31/03/2027.
// ---------------------------------------------------------------------------
export const FISCAL_START_MONTH = 4;
export const fiscalYearOf = (d) => (d.getMonth() + 1 >= FISCAL_START_MONTH ? d.getFullYear() : d.getFullYear() - 1);
export const fiscalLabel = (y) => `${y}–${y + 1}`;
// Quý dương lịch q tương ứng quý mấy của năm tài chính (null nếu năm tài chính không bắt đầu đầu quý)
export function fiscalQuarter(q) {
    const off = FISCAL_START_MONTH - 1;
    if (off % 3) return null;
    return ((q - 1 - off / 3 + 4) % 4) + 1;
}

// ---------------------------------------------------------------------------
// Kỳ báo cáo: tháng / quý / năm dương lịch / năm tài chính,
// kèm kỳ trước và cùng kỳ năm trước (so sánh cùng số ngày)
// ---------------------------------------------------------------------------
const KY = ['thang', 'quy', 'nam', 'ntc'];

export function periodRange(ky, year, idx) {
    if (ky === 'thang') return [new Date(year, idx - 1, 1), new Date(year, idx, 0)];
    if (ky === 'quy') return [new Date(year, (idx - 1) * 3, 1), new Date(year, idx * 3, 0)];
    if (ky === 'ntc') return [new Date(year, FISCAL_START_MONTH - 1, 1), new Date(year + 1, FISCAL_START_MONTH - 1, 0)];
    return [new Date(year, 0, 1), new Date(year, 11, 31)];
}
export function periodLabel(ky, year, idx) {
    if (ky === 'thang') return `Tháng ${idx}/${year}`;
    if (ky === 'quy') return `Quý ${idx}/${year}`;
    if (ky === 'ntc') return `Năm tài chính ${fiscalLabel(year)}`;
    return `Năm ${year}`;
}

export function resolvePeriod(q, today) {
    const ky = KY.includes(q.ky) ? q.ky : 'thang';
    const fyNow = fiscalYearOf(today);
    // Kỳ "ntc": nam = năm bắt đầu năm tài chính
    const year = parseInt(q.nam, 10) || (ky === 'ntc' ? fyNow : today.getFullYear());
    let idx = 1;
    if (ky === 'thang') idx = Math.min(12, Math.max(1, parseInt(q.thang, 10) || today.getMonth() + 1));
    if (ky === 'quy') idx = Math.min(4, Math.max(1, parseInt(q.quy, 10) || Math.floor(today.getMonth() / 3) + 1));

    const [start, end] = periodRange(ky, year, idx);
    const elapsedEnd = minDate(end, today);
    const elapsedDays = Math.max(0, dayDiff(start, elapsedEnd) + 1);
    const totalDays = dayDiff(start, end) + 1;
    const inProgress = today >= start && today < end;

    let pYear = year, pIdx = idx;
    if (ky === 'thang') { pIdx = idx - 1; if (pIdx < 1) { pIdx = 12; pYear--; } }
    else if (ky === 'quy') { pIdx = idx - 1; if (pIdx < 1) { pIdx = 4; pYear--; } }
    else pYear = year - 1;
    const [pStart, pEnd] = periodRange(ky, pYear, pIdx);
    const [yStart, yEnd] = periodRange(ky, year - 1, idx);
    const lfl = (s, e) => [s, minDate(e, addDays(s, Math.max(0, elapsedDays - 1)))];

    const fiscal = ky === 'ntc';
    // Năm của biểu đồ xu hướng 12 tháng & lũy kế: năm tài chính chứa kỳ đang xem (tháng, quý, năm tài chính);
    // riêng kỳ "Theo năm" dùng năm dương lịch 1/1–31/12.
    const tFiscal = ky !== 'nam';
    const tYear = tFiscal ? fiscalYearOf(start) : year;
    const trend = {
        fiscal: tFiscal, year: tYear,
        months: Array.from({ length: 12 }, (_, i) => {
            const d = new Date(tYear, (tFiscal ? FISCAL_START_MONTH - 1 : 0) + i, 1);
            return { y: d.getFullYear(), m: d.getMonth() + 1 };
        }),
        title: tFiscal ? `năm tài chính ${fiscalLabel(tYear)}` : `năm ${tYear}`,
        label: tFiscal ? `NTC ${fiscalLabel(tYear)}` : String(tYear),
        prevLabel: tFiscal ? `NTC ${fiscalLabel(tYear - 1)}` : String(tYear - 1),
    };
    // Mốc để chuyển qua lại giữa năm dương lịch và năm tài chính trên bộ lọc
    const anchor = start > today ? start : elapsedEnd;

    return {
        ky, year, idx, start, end, elapsedEnd, elapsedDays, totalDays, inProgress, fiscal,
        isFuture: start > today,
        label: periodLabel(ky, year, idx),
        prev: { label: periodLabel(ky, pYear, pIdx), range: lfl(pStart, pEnd) },
        yoy: { label: periodLabel(ky, year - 1, idx), range: lfl(yStart, yEnd) },
        timeShare: elapsedDays / totalDays,
        trend,
        // Cho bộ lọc: năm dương lịch / năm tài chính đang chọn, năm tài chính hiện tại, quý tài chính tương ứng
        sel: { cal: fiscal ? anchor.getFullYear() : year, fy: fiscal ? year : fiscalYearOf(anchor) },
        fyNow,
        fiscalQuarters: [null, 1, 2, 3, 4].map(x => (x ? fiscalQuarter(x) : null)),
    };
}

export function buildQuery(filters, extra = {}) {
    const q = { ...filters, ...extra };
    return Object.entries(q).filter(([, v]) => v !== undefined && v !== null && v !== '').map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`).join('&');
}

// ---------------------------------------------------------------------------
// Excel: sheet dạng bảng có tiêu đề, phụ đề, dòng tổng và căn chỉnh bản in
// ---------------------------------------------------------------------------
export const XL_FMT = { money: '#,##0', int: '#,##0', pct: '0.0%', date: 'dd/mm/yyyy', num1: '#,##0.0' };
export const toExcelDate = (d) => (d ? new Date(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate())) : null);

export function safeSheetName(name) {
    return name.replace(/[\\/?*[\]:]/g, '-').slice(0, 31);
}

// columns: [{ header, value: row => any, fmt?: 'money'|'int'|'pct'|'date'|'num1', total?: 'sum' }]
export function addTableSheet(wb, name, title, subtitle, columns, rows, { orientation = 'portrait', note } = {}) {
    const ws = wb.addWorksheet(safeSheetName(name));
    const n = columns.length;
    ws.mergeCells(1, 1, 1, n);
    ws.getCell(1, 1).value = title;
    ws.getCell(1, 1).font = { bold: true, size: 14 };
    ws.getCell(1, 1).alignment = { horizontal: 'center' };
    ws.mergeCells(2, 1, 2, n);
    ws.getCell(2, 1).value = subtitle;
    ws.getCell(2, 1).font = { italic: true, color: { argb: 'FF666666' } };
    let headerRow = 4;
    if (note) {
        ws.mergeCells(3, 1, 3, n);
        ws.getCell(3, 1).value = note;
        ws.getCell(3, 1).font = { size: 9, color: { argb: 'FF666666' } };
        headerRow = 5;
    }
    const border = { top: { style: 'thin' }, left: { style: 'thin' }, bottom: { style: 'thin' }, right: { style: 'thin' } };
    const hr = ws.getRow(headerRow);
    columns.forEach((c, i) => {
        const cell = hr.getCell(i + 1);
        cell.value = c.header;
        cell.font = { bold: true, color: { argb: 'FFFFFFFF' } };
        cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FF2C3E50' } };
        cell.alignment = { horizontal: 'center', vertical: 'middle', wrapText: true };
        cell.border = border;
    });
    let r = headerRow + 1;
    for (const row of rows) {
        const xr = ws.getRow(r++);
        columns.forEach((c, i) => {
            let v = c.value(row);
            if (v instanceof Date) v = toExcelDate(v);
            if (typeof v === 'number' && !Number.isFinite(v)) v = null;
            const cell = xr.getCell(i + 1);
            cell.value = v === undefined ? null : v;
            if (c.fmt) cell.numFmt = XL_FMT[c.fmt];
            cell.border = border;
        });
    }
    if (!rows.length) {
        ws.mergeCells(r, 1, r, n);
        ws.getCell(r, 1).value = 'Không có dữ liệu';
        ws.getCell(r, 1).alignment = { horizontal: 'center' };
        r++;
    } else if (columns.some(c => c.total)) {
        const tr = ws.getRow(r++);
        columns.forEach((c, i) => {
            const cell = tr.getCell(i + 1);
            if (i === 0) cell.value = 'TỔNG CỘNG';
            if (c.total === 'sum') {
                cell.value = rows.reduce((s, row) => s + (Number(c.value(row)) || 0), 0);
                cell.numFmt = XL_FMT[c.fmt || 'money'];
            }
            cell.font = { bold: true };
            cell.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: 'FFE8F0FB' } };
            cell.border = border;
        });
    }
    fitSheetForPrint(ws, { headerRow, orientation });
    return ws;
}
