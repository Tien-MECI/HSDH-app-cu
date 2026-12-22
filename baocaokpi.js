// baocaokpi.js
// Báo cáo KPI phòng kinh doanh: GET /baocao-kpi-phong-kinh-doanh (trang web) và GET /export-excel-kpi (Excel).
//
// Nguyên tắc tính (thống nhất với báo cáo kinh doanh):
//  - Doanh số KPI = Gia_tri_don_hang_thuc_ky (BR) của đơn hợp lệ (Đơn hàng, không Hủy đơn, không Không phê duyệt),
//    ghi nhận theo Ngay_phe_duyet.
//  - Nhân viên nhận diện theo MÃ (Ma_nguoi_tao, MA_NV, MA_NV_TAO...). Bảng chỉ có họ tên (Data_khach_hang,
//    Giao_viec...) thì đổi tên → mã qua Nhan_vien; tên trùng mà không phân biệt được thì để riêng, không gán bừa.
//  - KPI lấy từ KPI_CHI_TIEU (đang "Áp dụng"), phân bổ theo số ngày giao nhau với kỳ báo cáo; tên chỉ tiêu được
//    so khớp với số liệu đo được trong hệ thống (bảng METRICS). Chỉ tiêu không đo được vẫn hiển thị để bổ sung.

import exceljs from 'exceljs';
import {
    norm, str, plain, toNumber, toDate, toDateTime, dateOnly, addDays, dayDiff, inRange, fmtDate, todayVN,
    pctChange, ratio, fmtMoney, fmtMoneyShort, fmtPct, fmtDelta, fmtNum, periodRange, resolvePeriod, buildQuery,
    addTableSheet, XL_FMT,
} from './helpers/reportUtils.js';
import { parseOrders } from './baocaokinhdoanh.js';

// ---------------------------------------------------------------------------
// Cột (index 0-based) – theo cấu trúc bảng trên AppSheet
// ---------------------------------------------------------------------------
const KPI = { maKpi: 1, tenKpi: 2, boPhan: 3, viTri: 4, maNV: 5, hoTen: 6, moTa: 7, congThuc: 8, donVi: 9, mucTieu: 10, trongSo: 13, batDau: 14, ketThuc: 15, tinhTrang: 16 };
const KH = { soDt: 2, loai: 3, ten: 4, tinh: 7, nguon: 15, kdQuanLy: 17, ngayTao: 19, nguoiTao: 20 };
const CS = { khId: 1, khTen: 2, hinhThuc: 3, noiDung: 4, ngay: 5, maNV: 6, nguoiTao: 7, ketQua: 8, buocTiep: 9, ngayHen: 10 };
const GV = { ngayTao: 1, nguoiTao: 2, maViec: 5, nhom: 6, ten: 7, ghiChu: 8, nguoiNhan: 9, maNguoiNhan: 10 };
const GVCT = { maViec: 1, ten: 4, maDH: 5, ketQua: 11, ngayHt: 13 };
const BD = { maNV: 1, nguoiTao: 2, ngay: 3, kenh: 4, link: 5, anhZalo: 6 };
const BV = { maDH: 1, file: 4, ngayTao: 6, nguoiTao: 8, loaiYc: 9, tgBatDau: 10, tgTiepNhan: 11, tgHoanThanh: 12, kyThuat: 13 };
const CD = { ma: 1, thangNam: 3, ten: 4, kenh: 5, duKien: 6, thucTe: 7, lead: 8, nguoiTao: 10, maNguoiTao: 11, ngayNhap: 12 };
const QCCT = { ma: 1, lead: 5, chiPhi: 6, ngay: 7, nguoiTao: 8, maNguoiTao: 9 };
const NVC = { id: 0, ten: 1, phong: 6, boPhan: 7, nhom: 8, viTri: 9 };
const CC = { ngay: 1, trangThai: 2, loaiViec: 3, moTa: 10, nguoiTao: 11, maNV: 12, pheDuyet: 17 };

const CACHE_TTL_MS = 2 * 60 * 1000;
const KPI_CAP = 1.2;                 // mỗi chỉ tiêu tính điểm tối đa 120% để 1 chỉ tiêu vượt không che chỉ tiêu khác
const CARE_WINDOW_DAYS = 30;         // chăm sóc có hiệu quả nếu khách có báo giá/đơn trong 30 ngày sau đó
const FOLLOWUP_LOOKBACK_DAYS = 90;   // lịch hẹn quá hạn: chỉ xét hẹn trong 90 ngày gần nhất
const RECEIVE_SLA_MIN = 30;          // kỹ thuật tiếp nhận yêu cầu bản vẽ trong 30 phút
const OPEN_TASK_LOOKBACK_DAYS = 180; // việc được giao còn mở trong 180 ngày gần nhất
const LIST_LIMIT = 50;               // số dòng tối đa của danh sách trên web (Excel xuất đủ)
const UNKNOWN_CREATOR = '~?kh';      // hoa hồng QC của đơn mà khách không có trong Data_khach_hang

// ---------------------------------------------------------------------------
// Tiện ích nhỏ
// ---------------------------------------------------------------------------
const sum = (arr, f) => arr.reduce((s, x) => s + (f ? f(x) : x), 0);
const splitList = (v) => (v === null || v === undefined ? [] : String(v).split(',').map(s => s.trim()).filter(Boolean));
const fmtDM = (d) => `${d.getDate()}/${d.getMonth() + 1}`;

function median(arr) {
    const a = arr.filter(Number.isFinite).sort((x, y) => x - y);
    if (!a.length) return null;
    const h = Math.floor(a.length / 2);
    return a.length % 2 ? a[h] : (a[h - 1] + a[h]) / 2;
}

function groupBy(arr, keyFn) {
    const m = new Map();
    for (const x of arr) {
        const k = keyFn(x);
        if (!m.has(k)) m.set(k, []);
        m.get(k).push(x);
    }
    return m;
}

// Đếm theo nhóm → [{ name, count, share }] giảm dần
function countBy(arr, keyFn) {
    const m = new Map();
    for (const x of arr) { const k = keyFn(x); m.set(k, (m.get(k) || 0) + 1); }
    const total = arr.length;
    return [...m.entries()].map(([name, count]) => ({ name, count, share: total ? count / total : null })).sort((a, b) => b.count - a.count);
}

// Trọng số: "30%", "0,3", "30" → 0.3
function parseWeight(v) {
    if (v === null || v === undefined || v === '') return null;
    let n = toNumber(v);
    if (!(n > 0)) return null;
    if (String(v).includes('%') || n > 1) n /= 100;
    return n > 0 && n <= 1 ? n : null;
}

// THANG_NAM nhập tay: "12/2026", "T12/2026", "2026-12", hoặc ngày
function parseThangNam(v) {
    if (typeof v === 'number') return toDate(v);
    const s = str(v);
    let m = s.match(/(\d{1,2})\s*[/\-.]\s*(\d{4})/);
    if (m && +m[1] >= 1 && +m[1] <= 12) return new Date(+m[2], +m[1] - 1, 1);
    m = s.match(/(\d{4})\s*[/\-.]\s*(\d{1,2})/);
    if (m && +m[2] >= 1 && +m[2] <= 12) return new Date(+m[1], +m[2] - 1, 1);
    return null;
}

// ---------------------------------------------------------------------------
// Đọc dữ liệu: 3 file Google Sheets, mỗi file 1 lần batchGet; sheet nào lỗi thì đọc lẻ để không hỏng cả báo cáo
// ---------------------------------------------------------------------------
const OPTS = { valueRenderOption: 'UNFORMATTED_VALUE', dateTimeRenderOption: 'SERIAL_NUMBER' };
const RANGES = {
    main: {
        dh: 'Don_hang!A:BS', kpi: 'KPI_CHI_TIEU!A:S', kh: 'Data_khach_hang!A:U', cs: 'Cham_soc_khach_hang!A:L',
        gv: 'Giao_viec_kinh_doanh!A:K', gvct: 'Giao_viec_kd_chi_tiet!A:O', bd: 'Bao_cao_bai_dang_ban_hang!A:G',
        bv: 'data_file_ban_ve_dinh_kem!A:N',
    },
    qc: { cd: 'Chien_dich_quang_cao!A:M', qcct: 'Quang_cao_chi_tiet!A:J' },
    // Nhan_vien: chỉ đọc cột thông tin chung (A:J) và tình trạng (AH) – không đọc lương, mật khẩu, tài khoản
    hc: { nv: 'Nhan_vien!A:J', nvTT: 'Nhan_vien!AH:AH', cc: 'Cham_cong!A:R' },
};

async function fetchGroup(sheets, spreadsheetId, map) {
    const keys = Object.keys(map);
    const out = {}, missing = [];
    if (!spreadsheetId) {
        keys.forEach(k => { out[k] = []; missing.push(map[k]); });
        return { out, missing };
    }
    try {
        const res = await sheets.spreadsheets.values.batchGet({ spreadsheetId, ranges: keys.map(k => map[k]), ...OPTS });
        const vrs = res.data.valueRanges || [];
        keys.forEach((k, i) => { out[k] = ((vrs[i] && vrs[i].values) || []).slice(1); });
    } catch {
        // 1 sheet không tồn tại làm hỏng cả batch → đọc lẻ từng vùng
        await Promise.all(keys.map(async k => {
            try {
                const r = await sheets.spreadsheets.values.get({ spreadsheetId, range: map[k], ...OPTS });
                out[k] = (r.data.values || []).slice(1);
            } catch (err) {
                out[k] = [];
                missing.push(map[k]);
                console.warn(`⚠️ [KPI] Không đọc được ${map[k]}:`, err.message || err);
            }
        }));
    }
    return { out, missing };
}

let cache = null;

async function loadData(sheets, ids, { refresh = false } = {}) {
    if (!refresh && cache && Date.now() - cache.at < CACHE_TTL_MS) return cache.data;
    const [main, qc, hc] = await Promise.all([
        fetchGroup(sheets, ids.main, RANGES.main),
        fetchGroup(sheets, ids.qc, RANGES.qc),
        fetchGroup(sheets, ids.hc, RANGES.hc),
    ]);
    const data = { ...main.out, ...qc.out, ...hc.out, missing: [...main.missing, ...qc.missing, ...hc.missing], loadedAt: new Date() };
    cache = { at: Date.now(), data };
    return data;
}

// ---------------------------------------------------------------------------
// Danh bạ nhân viên & đổi tên → mã
// ---------------------------------------------------------------------------
function buildDirectory(nvRows, nvStatus, orders, kpiRows) {
    const list = [];
    const byId = new Map();
    const add = (p) => { if (p.id && !byId.has(p.id)) { byId.set(p.id, p); list.push(p); } };
    nvRows.forEach((r, i) => {
        const id = str(r[NVC.id]), ten = str(r[NVC.ten]);
        if (!id || !ten) return;
        const phong = str(r[NVC.phong]), boPhan = str(r[NVC.boPhan]);
        add({
            id, ten, phong, boPhan, nhom: str(r[NVC.nhom]), viTri: str(r[NVC.viTri]),
            nghiViec: norm(nvStatus[i] && nvStatus[i][0]) === 'nghỉ việc',
            isSales: norm(phong) === 'kinh doanh' || ['kinh doanh', 'truyền thông quảng cáo'].includes(norm(boPhan)),
            isMkt: norm(boPhan) === 'truyền thông quảng cáo',
        });
    });
    // Bổ sung người có mã trên đơn hàng / KPI nhưng không có trong Nhan_vien (hoặc không đọc được Nhan_vien)
    const extra = (id, ten) => add({ id, ten: ten || id, phong: '', boPhan: '', nhom: '', viTri: '', nghiViec: false, isSales: true, isMkt: false, synthetic: true });
    orders.forEach(o => { if (o.nvMa) extra(o.nvMa, str(o.nvTen)); });
    kpiRows.forEach(r => { const id = str(r[KPI.maNV]); if (id) extra(id, str(r[KPI.hoTen])); });

    const byName = new Map();
    list.forEach(p => { const k = norm(p.ten); if (!byName.has(k)) byName.set(k, []); byName.get(k).push(p); });
    list.forEach(p => { p.label = byName.get(norm(p.ten)).length > 1 ? `${p.ten} (${p.id})` : p.ten; });
    return { list, byId, byName };
}

function makeResolver(dir) {
    const unknown = new Map();          // key → nhãn, cho người không có trong danh bạ
    const ambiguousNames = new Set();
    const reg = (key, label) => { if (!unknown.has(key)) unknown.set(key, label); return key; };
    reg(UNKNOWN_CREATOR, '(không rõ người tạo khách)');
    function fromName(name) {
        const n = norm(name);
        if (!n) return null;
        const c = dir.byName.get(n);
        if (c && c.length === 1) return c[0].id;
        if (c && c.length > 1) {
            const active = c.filter(p => p.isSales && !p.nghiViec);
            if (active.length === 1) return active[0].id;
            ambiguousNames.add(str(name));
            return reg(`?${n}`, `${str(name)} (trùng tên, chưa rõ mã)`);
        }
        return reg(`~${n}`, str(name));
    }
    function fromId(id, name) {
        const i = str(id);
        if (i) return dir.byId.has(i) ? i : reg(i, str(name) || i);
        return fromName(name);
    }
    const person = (key) => dir.byId.get(key) || null;
    const label = (key) => (key ? (dir.byId.get(key)?.label || unknown.get(key) || key) : '(chưa rõ)');
    return { fromId, fromName, person, label, ambiguousNames };
}

// ---------------------------------------------------------------------------
// Chuẩn hoá các bảng
// ---------------------------------------------------------------------------
function parseAll(data, R, orders) {
    const customers = data.kh.map(r => ({
        id: str(r[KH.soDt]), ten: str(r[KH.ten]) || str(r[KH.soDt]), loai: str(r[KH.loai]) || 'Chưa phân loại',
        tinh: str(r[KH.tinh]), nguon: str(r[KH.nguon]) || '(chưa ghi nguồn)', ngayTao: toDate(r[KH.ngayTao]),
        creator: R.fromName(r[KH.nguoiTao]), owner: R.fromName(r[KH.kdQuanLy]),
    })).filter(c => c.id);
    const custById = new Map(customers.map(c => [c.id, c]));

    const care = data.cs.map(r => ({
        khId: str(r[CS.khId]), khTen: str(r[CS.khTen]) || custById.get(str(r[CS.khId]))?.ten || str(r[CS.khId]),
        hinhThuc: str(r[CS.hinhThuc]) || '(chưa ghi)', noiDung: str(r[CS.noiDung]), ngay: toDate(r[CS.ngay]),
        who: R.fromId(r[CS.maNV], r[CS.nguoiTao]), ketQua: str(r[CS.ketQua]) || '(chưa ghi)',
        buocTiep: str(r[CS.buocTiep]), ngayHen: toDate(r[CS.ngayHen]),
    })).filter(c => c.ngay);

    // Bài đăng: cùng cách đếm với cột ảo So_luong_bai_dang (Facebook/Tiktok đếm link, Zalo đếm ảnh)
    const posts = data.bd.map(r => {
        const kenh = str(r[BD.kenh]) || '(chưa ghi kênh)';
        const links = splitList(r[BD.link]).length, imgs = splitList(r[BD.anhZalo]).length;
        const k = plain(kenh);
        const soBai = k.includes('zalo') ? imgs : (k.includes('facebook') || k.includes('tiktok')) ? links : (links || imgs || 1);
        return { ngay: toDate(r[BD.ngay]), who: R.fromId(r[BD.maNV], r[BD.nguoiTao]), kenh, soBai };
    }).filter(p => p.ngay);

    const linesByTask = groupBy(data.gvct.filter(r => str(r[GVCT.maViec])), r => str(r[GVCT.maViec]));
    const tasks = data.gv.map(r => {
        const ma = str(r[GV.maViec]);
        const lines = (linesByTask.get(ma) || []).map(l => ({ ngayHt: toDate(l[GVCT.ngayHt]), ketQua: str(l[GVCT.ketQua]) }))
            .map(l => ({ ...l, done: !!l.ngayHt || plain(l.ketQua).includes('hoan thanh') }));
        const linesDone = lines.filter(l => l.done).length;
        const done = lines.length > 0 && linesDone === lines.length;
        return {
            ma, ngayTao: toDate(r[GV.ngayTao]), giver: str(r[GV.nguoiTao]), who: R.fromId(r[GV.maNguoiNhan], r[GV.nguoiNhan]),
            nhom: str(r[GV.nhom]), ten: str(r[GV.ten]) || '(chưa ghi)', ghiChu: str(r[GV.ghiChu]),
            lines: lines.length, linesDone, done,
            ngayXong: done ? lines.reduce((mx, l) => (l.ngayHt && (!mx || l.ngayHt > mx) ? l.ngayHt : mx), null) : null,
        };
    }).filter(t => t.ngayTao && t.ma);

    const orderById = new Map(orders.map(o => [o.maDH, o]));
    const drawings = data.bv.map(r => {
        const maDH = str(r[BV.maDH]);
        const start = toDateTime(r[BV.tgBatDau]), rec = toDateTime(r[BV.tgTiepNhan]), fin = toDateTime(r[BV.tgHoanThanh]);
        const hasFile = !!str(r[BV.file]);
        const o = orderById.get(maDH);
        return {
            maDH, ngay: dateOnly(start) || toDate(r[BV.ngayTao]), loaiYc: str(r[BV.loaiYc]) || '(chưa ghi)',
            kyThuat: str(r[BV.kyThuat]) || '(chưa phân công)', requester: o ? o.who : R.fromName(r[BV.nguoiTao]),
            khTen: o ? o.khTen : '', hasFile,
            receiveMin: start && rec && rec >= start ? (rec - start) / 60000 : null,
            // Thoi_gian_hoan_thanh chỉ có nghĩa khi đã đính kèm file (công thức AppSheet gán NOW() khi chưa có file)
            doneHours: hasFile && rec && fin && fin >= rec ? (fin - rec) / 3600000 : null,
        };
    }).filter(d => d.ngay);

    const detByCampaign = groupBy(data.qcct.filter(r => str(r[QCCT.ma])).map(r => ({
        ma: str(r[QCCT.ma]), ngay: toDate(r[QCCT.ngay]), lead: toNumber(r[QCCT.lead]), chiPhi: toNumber(r[QCCT.chiPhi]),
        who: R.fromId(r[QCCT.maNguoiTao], r[QCCT.nguoiTao]),
    })), d => d.ma);
    const campaigns = data.cd.map(r => {
        const ma = str(r[CD.ma]);
        const det = (detByCampaign.get(ma) || []).filter(d => d.ngay);
        return {
            ma, ten: str(r[CD.ten]) || ma, kenh: str(r[CD.kenh]) || '(chưa ghi kênh)', duKien: toNumber(r[CD.duKien]),
            who: R.fromId(r[CD.maNguoiTao], r[CD.nguoiTao]),
            month: parseThangNam(r[CD.thangNam]) || toDate(r[CD.ngayNhap]),
            det,
            chiPhiTong: det.length ? sum(det, d => d.chiPhi) : toNumber(r[CD.thucTe]),
            leadTong: det.length ? sum(det, d => d.lead) : toNumber(r[CD.lead]),
        };
    }).filter(c => c.ma);

    const attendance = data.cc.map(r => ({
        ngay: toDate(r[CC.ngay]), trangThai: str(r[CC.trangThai]), loaiViec: str(r[CC.loaiViec]) || '(chưa ghi)',
        moTa: str(r[CC.moTa]), who: R.fromId(r[CC.maNV], r[CC.nguoiTao]), pheDuyet: str(r[CC.pheDuyet]),
    })).filter(a => a.ngay && a.who);

    const kpis = data.kpi.map(r => ({
        maKpi: str(r[KPI.maKpi]), ten: str(r[KPI.tenKpi]), who: R.fromId(r[KPI.maNV], r[KPI.hoTen]),
        moTa: str(r[KPI.moTa]), donVi: str(r[KPI.donVi]), mucTieu: toNumber(r[KPI.mucTieu]),
        trongSo: parseWeight(r[KPI.trongSo]), batDau: toDate(r[KPI.batDau]), ketThuc: toDate(r[KPI.ketThuc]),
        apDung: norm(r[KPI.tinhTrang]) === 'áp dụng',
    })).filter(k => k.apDung && k.ten && k.who && k.mucTieu > 0 && k.batDau && k.ketThuc && k.ketThuc >= k.batDau);

    // Ngày tạo các dòng báo giá/đơn theo khách (để đo chăm sóc → báo giá, lịch hẹn đã xử lý)
    const rowsByKh = new Map();
    for (const o of orders) {
        if (!o.khId || !o.ngayTao || !(o.isQuote || o.isOrder)) continue;
        if (!rowsByKh.has(o.khId)) rowsByKh.set(o.khId, []);
        rowsByKh.get(o.khId).push(o.ngayTao);
    }
    // Lần mua đầu tiên & lần có đơn hợp lệ đầu tiên của mỗi khách (toàn công ty)
    const firstBuy = new Map(), firstValid = new Map();
    for (const o of orders) {
        if (!o.khId) continue;
        if (o.isRevenue) {
            const f = firstBuy.get(o.khId);
            if (!f || o.ngayDuyet < f.date) firstBuy.set(o.khId, { date: o.ngayDuyet, who: o.who });
        }
        if (o.isValidOrder && o.ngayTao) {
            const f = firstValid.get(o.khId);
            if (!f || o.ngayTao < f) firstValid.set(o.khId, o.ngayTao);
        }
    }
    return { customers, custById, care, posts, tasks, drawings, campaigns, attendance, kpis, rowsByKh, firstBuy, firstValid };
}

// ---------------------------------------------------------------------------
// Số đo theo người trong khoảng [s, e]
// ---------------------------------------------------------------------------
function emptyMetrics() {
    return {
        doanhSo: 0, soDon: 0, hoaHong: 0, hoaHongQC: 0, baoGia: 0, chot: 0, donHuy: 0, huyValue: 0,
        khMoiMua: 0, doanhSoKhMoi: 0, khTao: 0, khDaiLy: 0, khNhan: 0, khNhanChuyen: 0,
        chamSoc: 0, khChamSoc: 0, chamSocRa: 0, baiDang: 0, lead: 0, chiPhiQC: 0,
        viec: 0, viecXong: 0, dongViec: 0, dongViecXong: 0, banVe: 0,
        ngayCong: 0, ngayKhaoSat: 0, ngayVanPhong: 0, ngayNghi: 0, congChoDuyet: 0,
    };
}

function campaignInRange(c, s, e) {
    if (c.det.length) {
        const ds = c.det.filter(d => inRange(d.ngay, s, e));
        return { active: ds.length > 0, chiPhi: sum(ds, d => d.chiPhi), lead: sum(ds, d => d.lead), parts: ds };
    }
    const active = inRange(c.month, s, e);
    return { active, chiPhi: active ? c.chiPhiTong : 0, lead: active ? c.leadTong : 0, parts: null };
}

function computeMetrics(ctx, orders, s, e) {
    const M = new Map();
    const get = (k) => { if (!M.has(k)) M.set(k, emptyMetrics()); return M.get(k); };
    const newCust = new Set();
    for (const [kh, f] of ctx.firstBuy) if (inRange(f.date, s, e)) { newCust.add(kh); get(f.who).khMoiMua++; }

    for (const o of orders) {
        if (o.isRevenue && inRange(o.ngayDuyet, s, e)) {
            const m = get(o.who);
            m.doanhSo += o.revenue; m.soDon++; m.hoaHong += o.hoaHong;
            if (newCust.has(o.khId)) m.doanhSoKhMoi += o.revenue;
            if (o.hoaHongQC > 0) get(ctx.custById.get(o.khId)?.creator || UNKNOWN_CREATOR).hoaHongQC += o.hoaHongQC;
        }
        if ((o.isQuote || o.isOrder) && inRange(o.ngayTao, s, e)) {
            const m = get(o.who);
            m.baoGia++;
            if (o.isValidOrder) m.chot++;
        }
        if (o.isOrder && o.isCancelled && inRange(o.ngayHuy, s, e)) {
            const m = get(o.who);
            m.donHuy++; m.huyValue += o.giaTriThucKy || o.giaTriHeThong;
        }
    }
    for (const c of ctx.customers) {
        if (!inRange(c.ngayTao, s, e)) continue;
        if (c.creator) {
            const m = get(c.creator);
            m.khTao++;
            if (norm(c.loai) === 'đại lý') m.khDaiLy++;
        }
        if (c.owner && c.owner !== c.creator) {
            const m = get(c.owner);
            m.khNhan++;
            if (ctx.firstValid.has(c.id)) m.khNhanChuyen++;
        }
    }
    const caredBy = new Map();
    for (const c of ctx.care) {
        if (!inRange(c.ngay, s, e) || !c.who) continue;
        const m = get(c.who);
        m.chamSoc++;
        if (!caredBy.has(c.who)) caredBy.set(c.who, new Set());
        caredBy.get(c.who).add(c.khId);
        const rows = ctx.rowsByKh.get(c.khId);
        if (rows && rows.some(d => d >= c.ngay && dayDiff(c.ngay, d) <= CARE_WINDOW_DAYS)) m.chamSocRa++;
    }
    for (const [k, set] of caredBy) get(k).khChamSoc = set.size;
    for (const p of ctx.posts) if (p.who && inRange(p.ngay, s, e)) get(p.who).baiDang += p.soBai;
    for (const c of ctx.campaigns) {
        const r = campaignInRange(c, s, e);
        if (r.parts) r.parts.forEach(d => { const m = get(d.who || c.who); m.lead += d.lead; m.chiPhiQC += d.chiPhi; });
        else if (r.active && c.who) { const m = get(c.who); m.lead += r.lead; m.chiPhiQC += r.chiPhi; }
    }
    for (const t of ctx.tasks) {
        if (!t.who || !inRange(t.ngayTao, s, e)) continue;
        const m = get(t.who);
        m.viec++; if (t.done) m.viecXong++;
        m.dongViec += t.lines; m.dongViecXong += t.linesDone;
    }
    for (const d of ctx.drawings) if (d.requester && inRange(d.ngay, s, e)) get(d.requester).banVe++;

    const days = new Map();
    const daySet = (k, f) => { if (!days.has(k)) days.set(k, { lv: new Set(), ks: new Set(), vp: new Set(), ng: new Set() }); return days.get(k)[f]; };
    for (const a of ctx.attendance) {
        if (!inRange(a.ngay, s, e)) continue;
        const key = a.ngay.getTime();
        const tt = plain(a.trangThai);
        if (tt.includes('lam viec')) {
            daySet(a.who, 'lv').add(key);
            const lv = plain(a.loaiViec);
            if (lv.includes('khao sat')) daySet(a.who, 'ks').add(key);
            if (lv.includes('van phong')) daySet(a.who, 'vp').add(key);
            if (norm(a.pheDuyet) !== 'duyệt') get(a.who).congChoDuyet++;
        } else if (tt.includes('nghi')) daySet(a.who, 'ng').add(key);
    }
    for (const [k, d] of days) {
        const m = get(k);
        m.ngayCong = d.lv.size; m.ngayKhaoSat = d.ks.size; m.ngayVanPhong = d.vp.size; m.ngayNghi = d.ng.size;
    }
    return M;
}

function addMetrics(list) {
    const t = emptyMetrics();
    for (const m of list) for (const k of Object.keys(t)) t[k] += m[k] || 0;
    return t;
}

// ---------------------------------------------------------------------------
// Chỉ tiêu KPI: so khớp tên chỉ tiêu với số liệu đo được (thứ tự quan trọng: cụ thể trước, chung sau)
// ---------------------------------------------------------------------------
const METRICS = [
    { key: 'tyLeChot', label: 'Tỷ lệ chốt báo giá', kind: 'rate', test: t => /ty le/.test(t) && /(chot|chuyen doi|thanh cong)/.test(t), get: m => ratio(m.chot, m.baoGia) },
    { key: 'tyLeHuy', label: 'Tỷ lệ hủy đơn (giá trị)', kind: 'rate', lowerBetter: true, test: t => /ty le/.test(t) && /huy/.test(t), get: m => ratio(m.huyValue, m.doanhSo + m.huyValue) },
    { key: 'tyLeChamSoc', label: 'Tỷ lệ chăm sóc ra báo giá/đơn', kind: 'rate', test: t => /ty le/.test(t) && /cham soc/.test(t), get: m => ratio(m.chamSocRa, m.chamSoc) },
    { key: 'tyLeViec', label: 'Tỷ lệ hoàn thành việc được giao', kind: 'rate', test: t => /ty le/.test(t) && /(cong viec|giao viec|nhiem vu|hoan thanh)/.test(t), get: m => ratio(m.dongViecXong, m.dongViec) },
    { key: 'donHuy', label: 'Số đơn hủy', kind: 'count', lowerBetter: true, test: t => /huy/.test(t), get: m => m.donHuy },
    { key: 'doanhSoKhMoi', label: 'Doanh số khách mới', kind: 'sum', money: true, test: t => /(doanh so|doanh thu)/.test(t) && /khach (hang )?moi/.test(t), get: m => m.doanhSoKhMoi },
    { key: 'doanhSoKhCu', label: 'Doanh số khách cũ', kind: 'sum', money: true, test: t => /(doanh so|doanh thu)/.test(t) && /khach (hang )?cu/.test(t), get: m => m.doanhSo - m.doanhSoKhMoi },
    { key: 'doanhSo', label: 'Doanh số (giá trị thực ký)', kind: 'sum', money: true, test: t => /(doanh so|doanh thu|gia tri (don|hop dong))/.test(t), get: m => m.doanhSo },
    { key: 'hoaHong', label: 'Hoa hồng', kind: 'sum', money: true, test: t => /hoa hong/.test(t), get: m => m.hoaHong + m.hoaHongQC },
    { key: 'khDaiLy', label: 'Khách đại lý mới', kind: 'count', test: t => /dai ly/.test(t), get: m => m.khDaiLy },
    { key: 'khMoiMua', label: 'Khách mới phát sinh đơn', kind: 'count', test: t => /khach (hang )?moi/.test(t) && /(don|mua|phat sinh|chot|giao dich)/.test(t), get: m => m.khMoiMua },
    { key: 'khTao', label: 'Khách hàng mới (tạo data)', kind: 'count', test: t => /(khach (hang )?moi|data khach|du lieu khach|tim kiem khach|khach (hang )?tiem nang)/.test(t), get: m => m.khTao },
    { key: 'soDon', label: 'Số đơn hàng', kind: 'count', test: t => /(so (luong )?don|don hang|chot don)/.test(t), get: m => m.soDon },
    { key: 'baoGia', label: 'Số báo giá', kind: 'count', test: t => /bao gia/.test(t), get: m => m.baoGia },
    { key: 'chamSoc', label: 'Lượt chăm sóc khách hàng', kind: 'count', test: t => /(cham soc|lien he|goi dien|tiep can|tu van)/.test(t), get: m => m.chamSoc },
    { key: 'baiDang', label: 'Bài đăng bán hàng', kind: 'count', test: t => /(bai dang|dang bai|bai viet)/.test(t), get: m => m.baiDang },
    { key: 'lead', label: 'Số lead', kind: 'count', test: t => /lead/.test(t), get: m => m.lead },
    { key: 'khaoSat', label: 'Ngày khảo sát công trình', kind: 'count', test: t => /khao sat/.test(t), get: m => m.ngayKhaoSat },
    { key: 'ngayCong', label: 'Ngày công làm việc', kind: 'count', test: t => /(ngay cong|cham cong)/.test(t), get: m => m.ngayCong },
];
const matchMetric = (ten) => { const t = plain(ten); return METRICS.find(d => d.test(t)) || null; };

function gradeOf(score) {
    if (score === null || score === undefined) return { code: 'none', label: 'Chưa giao KPI', level: 'none' };
    if (score >= 1) return { code: 'dat', label: 'Đạt', level: 'good' };
    if (score >= 0.85) return { code: 'ganDat', label: 'Gần đạt', level: 'warning' };
    if (score >= 0.7) return { code: 'chuaDat', label: 'Chưa đạt', level: 'serious' };
    return { code: 'khongDat', label: 'Không đạt', level: 'critical' };
}

// Gom các dòng KPI của 1 người trong kỳ → danh sách chỉ tiêu có mục tiêu, thực hiện, % và điểm
function scorePerson(kpiRows, metrics, P) {
    const groups = new Map();
    for (const k of kpiRows) {
        const os = k.batDau > P.start ? k.batDau : P.start;
        const oe = k.ketThuc < P.end ? k.ketThuc : P.end;
        if (oe < os) continue;
        const overlap = dayDiff(os, oe) + 1;
        const share = overlap / (dayDiff(k.batDau, k.ketThuc) + 1);
        const def = matchMetric(k.ten);
        const gk = def ? def.key : `raw:${plain(k.ten)}`;
        if (!groups.has(gk)) groups.set(gk, { def, ten: k.ten, donVi: k.donVi, target: 0, rateW: 0, rateSum: 0, wSum: 0, wDays: 0, wMissing: false, rows: 0 });
        const g = groups.get(gk);
        g.rows++;
        if (def && def.kind === 'rate') {
            const t = k.mucTieu > 1 ? k.mucTieu / 100 : k.mucTieu;
            g.rateSum += t * overlap; g.rateW += overlap;
        } else g.target += k.mucTieu * share;
        if (k.trongSo !== null) { g.wSum += k.trongSo * overlap; g.wDays += overlap; } else g.wMissing = true;
    }
    const items = [...groups.values()].map(g => {
        const def = g.def;
        const target = def && def.kind === 'rate' ? (g.rateW ? g.rateSum / g.rateW : 0) : g.target;
        const weight = g.wDays ? g.wSum / g.wDays : null;
        const it = { ten: g.ten, donVi: g.donVi, metric: def ? def.key : null, metricLabel: def ? def.label : null, kind: def ? def.kind : null, money: !!(def && def.money), lowerBetter: !!(def && def.lowerBetter), target, weight, weightMissing: g.wMissing, measured: !!def };
        if (!def) return { ...it, actual: null, pct: null, forecastPct: null, evalPct: null, score: null };
        const actual = def.get(metrics);
        let pct = null, forecastPct = null;
        if (def.kind === 'rate') {
            if (actual !== null && target > 0) pct = def.lowerBetter ? (actual > 0 ? target / actual : KPI_CAP) : actual / target;
            forecastPct = pct;
        } else if (target > 0) {
            pct = def.lowerBetter ? (actual > 0 ? target / actual : KPI_CAP) : actual / target;
            forecastPct = P.inProgress && P.timeShare > 0 && !def.lowerBetter ? (actual / P.timeShare) / target : pct;
        }
        const evalPct = P.inProgress ? forecastPct : pct;
        return { ...it, actual, pct, forecastPct, evalPct, score: evalPct === null ? null : Math.max(0, Math.min(KPI_CAP, evalPct)) };
    });
    const scored = items.filter(i => i.score !== null);
    let score = null, coverage = null;
    if (scored.length) {
        const allW = scored.every(i => i.weight !== null);
        const w = (i) => (allW ? i.weight : 1);
        const tw = sum(scored, w);
        score = tw > 0 ? sum(scored, i => w(i) * i.score) / tw : null;
        coverage = items.every(i => i.weight !== null)
            ? ratio(sum(scored, i => i.weight), sum(items, i => i.weight))
            : scored.length / items.length;
    }
    return { items, score, coverage, weightsMissing: items.some(i => i.weightMissing) };
}

// ---------------------------------------------------------------------------
// Nhịp hoạt động: theo tuần (kỳ tháng) hoặc theo tháng (kỳ quý/năm)
// ---------------------------------------------------------------------------
function trendBuckets(P) {
    if (P.ky !== 'thang') {
        // Quý: 3 tháng; năm / năm tài chính: 12 tháng tính từ tháng đầu kỳ (năm tài chính vắt sang năm sau)
        const n = P.ky === 'quy' ? 3 : 12;
        return Array.from({ length: n }, (_, i) => {
            const d = new Date(P.start.getFullYear(), P.start.getMonth() + i, 1);
            const [s, e] = periodRange('thang', d.getFullYear(), d.getMonth() + 1);
            return { s, e, label: P.fiscal ? `T${d.getMonth() + 1}/${String(d.getFullYear()).slice(2)}` : `T${d.getMonth() + 1}` };
        });
    }
    const out = [];
    let s = P.start;
    while (s <= P.end) {
        let e = addDays(s, 6 - ((s.getDay() + 6) % 7));
        if (e > P.end) e = P.end;
        out.push({ s, e });
        s = addDays(e, 1);
    }
    // Gộp tuần lẻ quá ngắn (< 3 ngày) ở đầu/cuối tháng vào tuần kề
    if (out.length > 1 && dayDiff(out[0].s, out[0].e) < 2) { out[1].s = out[0].s; out.shift(); }
    const last = out.length - 1;
    if (out.length > 1 && dayDiff(out[last].s, out[last].e) < 2) { out[last - 1].e = out[last].e; out.pop(); }
    return out.map(b => ({ ...b, label: `${b.s.getDate()}–${fmtDM(b.e)}` }));
}

// ---------------------------------------------------------------------------
// Dựng báo cáo
// ---------------------------------------------------------------------------
function buildReport(data, query = {}, today = todayVN()) {
    const P = resolvePeriod(query, today);
    const orders = parseOrders(data.dh);
    const dir = buildDirectory(data.nv, data.nvTT, orders, data.kpi);
    const R = makeResolver(dir);
    for (const o of orders) o.who = R.fromId(o.nvMa, o.nvTen);
    const ctx = parseAll(data, R, orders);

    const cur = computeMetrics(ctx, orders, P.start, P.elapsedEnd);
    const prevM = computeMetrics(ctx, orders, ...P.prev.range);
    const kpiByWho = groupBy(ctx.kpis, k => k.who);

    // Danh sách người hiển thị: nhân viên kinh doanh đang làm + bất kỳ ai có KPI / phát sinh trong kỳ
    const SIGNAL = ['doanhSo', 'baoGia', 'chamSoc', 'khTao', 'khNhan', 'baiDang', 'lead', 'viec', 'hoaHongQC', 'donHuy'];
    const keys = new Set();
    dir.list.forEach(p => { if (p.isSales && !p.nghiViec && !p.synthetic) keys.add(p.id); });
    for (const [k, m] of cur) if (SIGNAL.some(f => m[f] > 0)) keys.add(k);
    for (const k of ctx.kpis) {
        if (k.batDau <= P.end && k.ketThuc >= P.start) keys.add(k.who);
    }

    // Bộ lọc nhân viên (dropdown): người kinh doanh đang làm + người có phát sinh/KPI trong 2 năm gần nhất
    const since = new Date(today.getFullYear() - 2, 0, 1);
    const listKeys = new Set(keys);
    for (const o of orders) if (o.who && ((o.ngayTao && o.ngayTao >= since) || (o.ngayDuyet && o.ngayDuyet >= since))) listKeys.add(o.who);
    for (const k of ctx.kpis) if (k.ketThuc >= since) listKeys.add(k.who);
    const nhanVienList = [...listKeys].map(k => ({ key: k, label: R.label(k) })).sort((a, b) => a.label.localeCompare(b.label, 'vi'));
    const nvFilter = query.nv && listKeys.has(query.nv) ? { key: query.nv, label: R.label(query.nv) } : null;
    const inScope = (k) => !nvFilter || k === nvFilter.key;
    if (nvFilter) keys.add(nvFilter.key);   // người đã chọn luôn có dòng, kể cả khi kỳ này không phát sinh

    const rows = [...keys].filter(inScope).map(k => {
        const p = R.person(k);
        const m = cur.get(k) || emptyMetrics();
        const pm = prevM.get(k) || emptyMetrics();
        const sc = scorePerson(kpiByWho.get(k) || [], m, P);
        const ds = sc.items.find(i => i.metric === 'doanhSo');
        return {
            key: k, label: R.label(k), boPhan: p ? (p.boPhan || p.phong) : '', isMkt: !!(p && p.isMkt), nghiViec: !!(p && p.nghiViec),
            m, prev: pm, items: sc.items, score: sc.score, coverage: sc.coverage, weightsMissing: sc.weightsMissing,
            grade: gradeOf(sc.score),
            kpiDoanhSo: ds ? { target: ds.target, pct: ds.pct, forecastPct: ds.forecastPct } : null,
            tyLeChot: ratio(m.chot, m.baoGia), giaTriTB: m.soDon ? m.doanhSo / m.soDon : null,
            tyLeChamSocRa: ratio(m.chamSocRa, m.chamSoc), tyLeViec: ratio(m.dongViecXong, m.dongViec),
        };
    }).sort((a, b) => (b.score ?? -1) - (a.score ?? -1) || b.m.doanhSo - a.m.doanhSo || a.label.localeCompare(b.label, 'vi'));

    const T = addMetrics(rows.map(r => r.m));
    const TP = addMetrics(rows.map(r => r.prev));

    // Chẩn đoán nguyên nhân cho người dưới kế hoạch doanh số: tìm khâu yếu nhất của phễu so với trung vị phòng
    //   chăm sóc → báo giá → chốt → giá trị đơn
    const active = rows.filter(r => r.m.baoGia > 0 || r.m.chamSoc > 0);
    const med = { chamSoc: median(active.map(r => r.m.chamSoc)) || 0, baoGia: median(active.map(r => r.m.baoGia)) || 0 };
    const teamRate = ratio(T.chot, T.baoGia), teamAvg = T.soDon ? T.doanhSo / T.soDon : null;
    const DIAG = {
        hoatDong: { label: 'Ít hoạt động', action: 'Tăng số lượt tiếp cận/chăm sóc và báo giá mỗi tuần; TP giao chỉ tiêu hoạt động theo tuần và kiểm tra hằng ngày.' },
        raBaoGia: { label: 'Chăm sóc ít ra báo giá', action: 'Chăm sóc nhiều nhưng ít báo giá: rà lại danh sách khách đang chăm sóc (đúng nhu cầu, đúng người quyết định?), chủ động đề xuất khảo sát và báo giá sớm.' },
        chuyenDoi: { label: 'Tỷ lệ chốt thấp', action: 'Rà các báo giá chưa chốt cùng nhân viên (giá, tốc độ phản hồi, đối thủ); kèm cặp kỹ năng chốt hoặc cho đi cùng người chốt tốt.' },
        giaTri: { label: 'Giá trị đơn nhỏ', action: 'Hướng vào khách công trình/đại lý quy mô lớn hơn và bán kèm (cửa, phụ kiện, lắp đặt).' },
        khac: { label: 'Cần xem chi tiết', action: 'Hoạt động và chuyển đổi không thấp bất thường: kiểm tra đơn chờ duyệt, đơn hủy và khách lớn bị chậm.' },
    };
    for (const r of rows) {
        r.diagnosis = null;
        const ev = r.kpiDoanhSo ? (P.inProgress ? r.kpiDoanhSo.forecastPct : r.kpiDoanhSo.pct) : null;
        if (ev === null || ev >= 0.85 || P.isFuture) continue;
        const careLow = r.m.chamSoc < 0.6 * med.chamSoc, quoteLow = r.m.baoGia < 0.6 * med.baoGia;
        let code = 'khac';
        if (quoteLow) code = careLow ? 'hoatDong' : 'raBaoGia';
        else if (teamRate !== null && r.m.baoGia >= 3 && (r.tyLeChot ?? 0) < 0.7 * teamRate) code = 'chuyenDoi';
        else if (teamAvg && r.m.soDon >= 2 && (r.giaTriTB ?? 0) < 0.6 * teamAvg) code = 'giaTri';
        r.diagnosis = { code, ...DIAG[code] };
    }

    // --- Tổng quan
    const scoredRows = rows.filter(r => r.score !== null);
    const grades = { dat: 0, ganDat: 0, chuaDat: 0, khongDat: 0, none: 0 };
    rows.forEach(r => { grades[r.grade.code]++; });
    const target = sum(rows, r => (r.kpiDoanhSo ? r.kpiDoanhSo.target : 0));
    const forecast = P.inProgress && P.elapsedDays > 0 ? T.doanhSo / P.elapsedDays * P.totalDays : T.doanhSo;
    const remainingDays = Math.max(0, dayDiff(P.elapsedEnd, P.end));
    const adSpend = T.chiPhiQC, adSpendPrev = TP.chiPhiQC;
    const costOfSales = T.hoaHong + T.hoaHongQC + adSpend;
    const costOfSalesPrev = TP.hoaHong + TP.hoaHongQC + adSpendPrev;
    const overview = {
        revenue: T.doanhSo, revenuePrev: TP.doanhSo, deltaPrev: pctChange(T.doanhSo, TP.doanhSo), soDon: T.soDon,
        target, kpiPct: ratio(T.doanhSo, target), forecast, forecastPct: ratio(forecast, target), remainingDays,
        neededPerDay: target > T.doanhSo && remainingDays > 0 ? (target - T.doanhSo) / remainingDays : 0,
        scored: scoredRows.length, avgScore: scoredRows.length ? sum(scoredRows, r => r.score) / scoredRows.length : null, grades,
        hoaHong: T.hoaHong, hoaHongQC: T.hoaHongQC, adSpend, costOfSales,
        costRate: ratio(costOfSales, T.doanhSo), costRatePrev: ratio(costOfSalesPrev, TP.doanhSo),
        baoGia: T.baoGia, baoGiaPrev: TP.baoGia, tyLeChot: ratio(T.chot, T.baoGia), tyLeChotPrev: ratio(TP.chot, TP.baoGia),
        chamSoc: T.chamSoc, chamSocPrev: TP.chamSoc, tyLeChamSocRa: ratio(T.chamSocRa, T.chamSoc),
        khTao: T.khTao, khTaoPrev: TP.khTao, khMoiMua: T.khMoiMua, khMoiMuaPrev: TP.khMoiMua,
        baiDang: T.baiDang, baiDangPrev: TP.baiDang, lead: T.lead, leadPrev: TP.lead, cpl: ratio(adSpend, T.lead),
        viec: T.viec, tyLeViec: ratio(T.dongViecXong, T.dongViec), congChoDuyet: T.congChoDuyet,
    };

    // --- Chỉ tiêu chi tiết (ma trận người × chỉ tiêu)
    const kpiItems = [];
    rows.forEach(r => r.items.forEach(i => kpiItems.push({ ...i, who: r.key, label: r.label })));
    const unmeasured = countBy(kpiItems.filter(i => !i.measured), i => i.ten);

    // --- Nhịp hoạt động
    const scopeOrders = orders.filter(o => inScope(o.who));
    const trend = trendBuckets(P).map(b => {
        const future = b.s > today;
        const e = b.e < P.elapsedEnd ? b.e : P.elapsedEnd;
        if (future) return { label: b.label, future: true, chamSoc: null, baoGia: null, chot: null, doanhSo: null };
        return {
            label: b.label, partial: b.e > today,
            chamSoc: ctx.care.filter(c => inScope(c.who) && inRange(c.ngay, b.s, e)).length,
            baoGia: scopeOrders.filter(o => (o.isQuote || o.isOrder) && inRange(o.ngayTao, b.s, e)).length,
            chot: scopeOrders.filter(o => o.isRevenue && inRange(o.ngayDuyet, b.s, e)).length,
            doanhSo: sum(scopeOrders.filter(o => o.isRevenue && inRange(o.ngayDuyet, b.s, e)), o => o.revenue),
        };
    });

    // --- Chăm sóc khách hàng & lịch hẹn (tại hôm nay)
    const careIn = ctx.care.filter(c => inScope(c.who) && inRange(c.ngay, P.start, P.elapsedEnd));
    const lastCare = new Map();
    for (const c of ctx.care) { const l = lastCare.get(c.khId); if (!l || c.ngay >= l.ngay) lastCare.set(c.khId, c); }
    const overdue = [], upcoming = [];
    for (const c of lastCare.values()) {
        if (!c.ngayHen || !inScope(c.who)) continue;
        const rowsKh = ctx.rowsByKh.get(c.khId) || [];
        if (rowsKh.some(d => d >= c.ngayHen)) continue;           // khách đã có báo giá/đơn sau ngày hẹn
        const late = dayDiff(c.ngayHen, today);
        if (late > 0 && late <= FOLLOWUP_LOOKBACK_DAYS) overdue.push({ ...c, label: R.label(c.who), late });
        else if (late <= 0 && late >= -7) upcoming.push({ ...c, label: R.label(c.who), inDays: -late });
    }
    overdue.sort((a, b) => b.late - a.late);
    upcoming.sort((a, b) => a.inDays - b.inDays);
    overview.henQuaHan = overdue.length; overview.henSapToi = upcoming.length;
    rows.forEach(r => { r.henQuaHan = overdue.filter(o => o.who === r.key).length; });

    const care = {
        total: careIn.length, byHinhThuc: countBy(careIn, c => c.hinhThuc), byKetQua: countBy(careIn, c => c.ketQua),
        overdue, upcoming,
    };

    // --- Khách hàng mới tạo & khách được bàn giao
    const custIn = ctx.customers.filter(c => inRange(c.ngayTao, P.start, P.elapsedEnd) && (inScope(c.creator) || inScope(c.owner)));
    const bySource = [...groupBy(custIn.filter(c => inScope(c.creator)), c => c.nguon).entries()].map(([name, list]) => ({
        name, count: list.length, converted: list.filter(c => ctx.firstValid.has(c.id)).length, won: list.filter(c => ctx.firstBuy.has(c.id)).length,
    })).map(x => ({ ...x, rate: ratio(x.won, x.count) })).sort((a, b) => b.count - a.count);
    const revByKh = new Map();
    for (const o of orders) if (o.isRevenue && inRange(o.ngayDuyet, P.start, P.elapsedEnd)) revByKh.set(o.khId, (revByKh.get(o.khId) || 0) + o.revenue);
    const handed = custIn.filter(c => c.owner && c.owner !== c.creator && inScope(c.owner));
    const handover = [...groupBy(handed, c => c.owner).entries()].map(([k, list]) => {
        // converted = đã lên báo giá/đơn (chưa hủy); won = đã có đơn được duyệt có giá trị thực ký
        const converted = list.filter(c => ctx.firstValid.has(c.id)).length;
        const won = list.filter(c => ctx.firstBuy.has(c.id)).length;
        return {
            key: k, label: R.label(k), received: list.length, fromMkt: list.filter(c => R.person(c.creator)?.isMkt).length,
            converted, won, rate: ratio(won, list.length), revenue: sum(list, c => revByKh.get(c.id) || 0),
        };
    }).sort((a, b) => b.received - a.received);
    const customers = {
        created: custIn.filter(c => inScope(c.creator)).map(c => ({ ...c, creatorLabel: R.label(c.creator), ownerLabel: c.owner ? R.label(c.owner) : '', converted: ctx.firstValid.has(c.id), won: ctx.firstBuy.has(c.id) }))
            .sort((a, b) => b.ngayTao - a.ngayTao),
        bySource, handover,
        handoverTotal: { received: sum(handover, h => h.received), converted: sum(handover, h => h.converted), won: sum(handover, h => h.won), revenue: sum(handover, h => h.revenue) },
    };

    // --- Marketing: chiến dịch, kênh, bài đăng, hiệu quả quảng cáo
    const camps = ctx.campaigns.map(c => ({ c, r: campaignInRange(c, P.start, P.elapsedEnd) }))
        .filter(x => x.r.active && (inScope(x.c.who) || (x.r.parts || []).some(d => inScope(d.who))))
        .map(({ c, r }) => ({
            ma: c.ma, ten: c.ten, kenh: c.kenh, label: R.label(c.who), duKien: c.duKien, chiPhi: r.chiPhi, lead: r.lead,
            cpl: ratio(r.chiPhi, r.lead), chiPhiTong: c.chiPhiTong, leadTong: c.leadTong, budgetUse: ratio(c.chiPhiTong, c.duKien),
            hasDetail: c.det.length > 0,
        })).sort((a, b) => b.chiPhi - a.chiPhi);
    const byChannel = [...groupBy(camps, c => c.kenh).entries()].map(([name, list]) => ({
        name, campaigns: list.length, chiPhi: sum(list, c => c.chiPhi), lead: sum(list, c => c.lead),
    })).map(x => ({ ...x, cpl: ratio(x.chiPhi, x.lead) })).sort((a, b) => b.chiPhi - a.chiPhi);
    const postsIn = ctx.posts.filter(p => inScope(p.who) && inRange(p.ngay, P.start, P.elapsedEnd));
    const postByChannel = [...groupBy(postsIn, p => p.kenh).entries()].map(([name, list]) => ({ name, soBai: sum(list, p => p.soBai) })).sort((a, b) => b.soBai - a.soBai);
    const mktCust = new Set(ctx.customers.filter(c => R.person(c.creator)?.isMkt).map(c => c.id));
    const revMkt = sum(orders.filter(o => o.isRevenue && inRange(o.ngayDuyet, P.start, P.elapsedEnd) && mktCust.has(o.khId) && inScope(o.who)), o => o.revenue);
    const mktCreatedIn = ctx.customers.filter(c => inRange(c.ngayTao, P.start, P.elapsedEnd) && R.person(c.creator)?.isMkt && inScope(c.creator)).length;
    const marketing = {
        campaigns: camps, byChannel, posts: postByChannel, postsTotal: sum(postByChannel, x => x.soBai),
        chiPhi: sum(camps, c => c.chiPhi), lead: sum(camps, c => c.lead), duKien: sum(camps, c => c.duKien),
        overBudget: camps.filter(c => c.budgetUse !== null && c.budgetUse > 1),
        revenueMkt: revMkt, mktCreated: mktCreatedIn,
    };
    marketing.cpl = ratio(marketing.chiPhi, marketing.lead);
    marketing.roas = ratio(revMkt, marketing.chiPhi);

    // --- Hoa hồng (Kế toán)
    const revIn = scopeOrders.filter(o => o.isRevenue && inRange(o.ngayDuyet, P.start, P.elapsedEnd));
    const commission = {
        rows: rows.filter(r => r.m.doanhSo > 0 || r.m.hoaHongQC > 0).map(r => ({
            key: r.key, label: r.label, doanhSo: r.m.doanhSo, hoaHong: r.m.hoaHong, rate: ratio(r.m.hoaHong, r.m.doanhSo), hoaHongQC: r.m.hoaHongQC, tong: r.m.hoaHong + r.m.hoaHongQC,
        })).sort((a, b) => b.tong - a.tong),
        missing: revIn.filter(o => !(o.hoaHong > 0)).map(o => ({ ...o, label: R.label(o.who), lyDo: o.chietKhau > 0 && o.chietKhau < 0.05 ? 'Chiết khấu 0–5%: công thức chưa có mức hoa hồng' : 'Chưa tính hoa hồng' })),
        ckSuspect: revIn.filter(o => o.chietKhau > 1).map(o => ({ ...o, label: R.label(o.who) })),
    };
    commission.total = { doanhSo: sum(commission.rows, r => r.doanhSo), hoaHong: sum(commission.rows, r => r.hoaHong), hoaHongQC: sum(commission.rows, r => r.hoaHongQC) };

    // --- Công việc được giao
    const openTasks = ctx.tasks.filter(t => !t.done && inScope(t.who) && dayDiff(t.ngayTao, today) <= OPEN_TASK_LOOKBACK_DAYS && t.ngayTao <= today)
        .map(t => ({ ...t, label: R.label(t.who), age: dayDiff(t.ngayTao, today) })).sort((a, b) => b.age - a.age);
    const tasks = {
        rows: rows.filter(r => r.m.viec > 0).map(r => ({ key: r.key, label: r.label, viec: r.m.viec, xong: r.m.viecXong, dong: r.m.dongViec, dongXong: r.m.dongViecXong, rate: r.tyLeViec, open: openTasks.filter(t => t.who === r.key).length }))
            .sort((a, b) => b.viec - a.viec),
        open: openTasks,
        noDetail: ctx.tasks.filter(t => inScope(t.who) && inRange(t.ngayTao, P.start, P.elapsedEnd) && t.lines === 0).length,
    };

    // --- Hỗ trợ kỹ thuật (yêu cầu bản vẽ của đơn do NVKD phụ trách)
    const drw = ctx.drawings.filter(d => inScope(d.requester) && inRange(d.ngay, P.start, P.elapsedEnd));
    const techStat = (list) => {
        const rec = list.map(d => d.receiveMin).filter(v => v !== null);
        const done = list.map(d => d.doneHours).filter(v => v !== null);
        return {
            count: list.length, medianReceive: median(rec), slaRate: rec.length ? rec.filter(v => v <= RECEIVE_SLA_MIN).length / rec.length : null,
            medianDoneHours: median(done), pending: list.filter(d => !d.hasFile).length, orders: new Set(list.map(d => d.maDH)).size,
        };
    };
    const tech = {
        ...techStat(drw),
        byKyThuat: [...groupBy(drw, d => d.kyThuat).entries()].map(([name, list]) => ({ name, ...techStat(list) })).sort((a, b) => b.count - a.count),
        byRequester: [...groupBy(drw, d => d.requester || '(chưa rõ)').entries()].map(([k, list]) => ({ label: R.label(k), ...techStat(list) })).map(x => ({ ...x, perOrder: ratio(x.count, x.orders) })).sort((a, b) => b.count - a.count),
        byLoai: countBy(drw, d => d.loaiYc),
    };
    tech.perOrder = ratio(tech.count, tech.orders);

    // --- Chấm công (nhân viên trong danh sách)
    const attIn = ctx.attendance.filter(a => inScope(a.who) && keys.has(a.who) && inRange(a.ngay, P.start, P.elapsedEnd));
    const attendance = {
        rows: rows.filter(r => r.m.ngayCong || r.m.ngayNghi || r.m.congChoDuyet).map(r => ({ key: r.key, label: r.label, ngayCong: r.m.ngayCong, khaoSat: r.m.ngayKhaoSat, vanPhong: r.m.ngayVanPhong, nghi: r.m.ngayNghi, choDuyet: r.m.congChoDuyet }))
            .sort((a, b) => b.ngayCong - a.ngayCong),
        byLoai: countBy(attIn.filter(a => plain(a.trangThai).includes('lam viec')), a => a.loaiViec),
        choDuyet: T.congChoDuyet,
    };

    // --- Chất lượng dữ liệu
    const nkZero = orders.filter(o => inScope(o.who) && o.isValidOrder && o.mang === 'nhom' && inRange(o.ngayDuyet, P.start, P.elapsedEnd) && !(o.giaTriThucKy > 0));
    const dataQuality = {
        missingSources: data.missing || [],
        ambiguousNames: [...R.ambiguousNames],
        nkZero: { count: nkZero.length, value: sum(nkZero, o => o.giaTriHeThong) },
        nvNoKpi: rows.filter(r => !r.items.length && (r.m.doanhSo > 0 || !r.nghiViec) && !r.isMkt).map(r => r.label),
        mktNoKpi: rows.filter(r => !r.items.length && r.isMkt).map(r => r.label),
        weightsMissing: rows.filter(r => r.weightsMissing).map(r => r.label),
        unmeasured,
    };

    const m = {
        today, loadedAt: data.loadedAt || new Date(), period: P,
        filters: { ky: P.ky, thang: P.ky === 'thang' ? P.idx : undefined, quy: P.ky === 'quy' ? P.idx : undefined, nam: P.year, nv: nvFilter ? nvFilter.key : undefined },
        nvFilter, nhanVienList, rows, totals: T, totalsPrev: TP, overview, kpiItems, trend, care, customers, marketing,
        commission, tasks, tech, attendance, dataQuality, hasKpi: ctx.kpis.length > 0,
        constants: { KPI_CAP, CARE_WINDOW_DAYS, FOLLOWUP_LOOKBACK_DAYS, RECEIVE_SLA_MIN, OPEN_TASK_LOOKBACK_DAYS, LIST_LIMIT },
        metricCatalog: METRICS.map(d => ({ label: d.label, kind: d.kind, lowerBetter: !!d.lowerBetter })),
    };
    m.insights = buildInsights(m);
    return m;
}

// ---------------------------------------------------------------------------
// Nhận định & đề xuất (dựa trên quy tắc). level: critical | serious | warning | info | good
// ---------------------------------------------------------------------------
function buildInsights(m) {
    const P = m.period, O = m.overview, DQ = m.dataQuality, out = [];
    const push = (level, audience, title, detail, action) => out.push({ level, audience, title, detail, action });
    const names = (list, f, n = 6) => list.slice(0, n).map(f).join(' · ') + (list.length > n ? ` … (+${list.length - n})` : '');
    const who = m.nvFilter ? m.nvFilter.label : 'Phòng';

    if (P.isFuture) {
        push('info', ['TGĐ', 'TPKD'], `${P.label} chưa bắt đầu`, 'Chưa có số liệu phát sinh.', 'Chọn kỳ khác để xem báo cáo.');
        return out;
    }

    // 1. Kế hoạch doanh số
    if (O.target > 0) {
        const basis = P.inProgress ? O.forecastPct : O.kpiPct;
        const lv = basis >= 1 ? 'good' : basis >= 0.85 ? 'warning' : basis >= 0.7 ? 'serious' : 'critical';
        push(lv, ['TGĐ', 'TPKD'],
            P.inProgress ? `${who} dự báo đạt ${fmtPct(O.forecastPct)} KPI doanh số ${P.label.toLowerCase()}` : `${who} đạt ${fmtPct(O.kpiPct)} KPI doanh số ${P.label.toLowerCase()}`,
            `Thực hiện ${fmtMoneyShort(O.revenue)} / mục tiêu ${fmtMoneyShort(O.target)}${P.inProgress ? ` sau ${fmtPct(P.timeShare)} thời gian; giữ tốc độ này cuối kỳ ước ${fmtMoneyShort(O.forecast)}` : ''}.`,
            basis < 1 && O.neededPerDay > 0 ? `Cần bình quân ${fmtMoneyShort(O.neededPerDay)}/ngày trong ${O.remainingDays} ngày còn lại; tập trung vào báo giá đang mở và đơn chờ duyệt (xem Báo cáo kinh doanh).`
                : basis >= 1 ? 'Duy trì; cân nhắc nâng mục tiêu kỳ sau cho người vượt xa kế hoạch.' : null);
    } else if (m.hasKpi && m.nvFilter) {
        push('info', ['TPKD', 'NVKD'], `${m.nvFilter.label} chưa có chỉ tiêu doanh số trong kỳ`, 'Không có dòng KPI_CHI_TIEU "Doanh số" đang áp dụng cho mã nhân viên này.',
            'Bổ sung chỉ tiêu theo mã NV để theo dõi % hoàn thành.');
    } else if (!m.hasKpi) {
        push('info', ['TGĐ', 'TPKD'], 'Chưa có chỉ tiêu KPI để chấm điểm', 'Bảng KPI_CHI_TIEU chưa có chỉ tiêu đang "Áp dụng" trong kỳ.',
            'Nhập chỉ tiêu cho từng nhân viên theo MÃ NV (doanh số, số báo giá, lượt chăm sóc, khách mới…), kèm trọng số, để báo cáo chấm điểm tự động.');
    }

    // 2. Phân bố kết quả KPI
    if (!m.nvFilter && O.scored >= 2) {
        const bad = m.rows.filter(r => r.grade.code === 'khongDat' || r.grade.code === 'chuaDat');
        const good = m.rows.filter(r => r.grade.code === 'dat');
        push(bad.length > O.scored / 2 ? 'serious' : bad.length ? 'warning' : 'good', ['TGĐ', 'TPKD'],
            `${good.length}/${O.scored} nhân viên đạt KPI${P.inProgress ? ' (theo dự báo cuối kỳ)' : ''} · điểm TB ${fmtPct(O.avgScore)}`,
            bad.length ? `Dưới 85%: ${names(bad, r => `${r.label} ${fmtPct(r.score)}`)}` : 'Không có nhân viên dưới 85%.',
            bad.length ? 'Họp 1:1 với từng người dưới 85%: thống nhất nguyên nhân (xem cột Chẩn đoán) và mục tiêu tuần.' : null);
    }

    // 3. Chẩn đoán nguyên nhân
    const diag = groupBy(m.rows.filter(r => r.diagnosis), r => r.diagnosis.code);
    for (const [, list] of diag) {
        const d = list[0].diagnosis;
        push(d.code === 'khac' ? 'info' : 'warning', ['TPKD'], `${d.label}: ${list.length} nhân viên dưới kế hoạch doanh số`,
            names(list, r => `${r.label} (${r.m.chamSoc} chăm sóc, ${r.m.baoGia} báo giá, chốt ${fmtPct(r.tyLeChot)})`, 4), d.action);
    }

    // 4. Lịch hẹn quá hạn
    if (m.care.overdue.length) {
        const byWho = countBy(m.care.overdue, o => o.label);
        push(m.care.overdue.length >= 20 ? 'serious' : 'warning', ['NVKD', 'TPKD'], `${m.care.overdue.length} lịch hẹn chăm sóc đã quá hạn chưa liên hệ lại`,
            `Nhiều nhất: ${names(byWho, x => `${x.name} ${x.count}`, 4)}. Trễ lâu nhất ${m.care.overdue[0].late} ngày (${m.care.overdue[0].khTen}).`,
            'Nhân viên gọi lại trong tuần này và cập nhật kết quả trên AppSheet; TP kiểm tra danh sách mỗi sáng thứ Hai.');
    }

    // 5. Khách được bàn giao (lead từ TTQC / người khác)
    const H = m.customers.handoverTotal;
    if (H.received >= 3) {
        const rate = ratio(H.won, H.received);
        const pending = H.converted - H.won;
        push(rate < 0.15 ? 'warning' : 'info', ['TGĐ', 'TPKD'], `Khách được bàn giao: ${H.received} khách, ${fmtPct(rate)} đã chốt đơn`,
            `${H.converted} khách đã lên báo giá/đơn, ${H.won} khách đã có đơn duyệt. Theo người nhận (chốt/nhận): `
            + names(m.customers.handover, h => `${h.label} ${h.won}/${h.received}`, 5) + `. Doanh số duyệt trong kỳ từ nhóm này ${fmtMoneyShort(H.revenue)}.`,
            rate < 0.15 ? 'Rà chất lượng lead với TTQC (đúng đối tượng?) và tốc độ liên hệ của kinh doanh (gọi trong 24 giờ đầu).'
                : pending > 0 ? `Theo sát ${pending} khách đã có báo giá/đơn nhưng chưa được duyệt.` : null);
    }

    // 6. Marketing
    const MK = m.marketing;
    if (MK.chiPhi > 0) {
        const ch = MK.byChannel.filter(c => c.lead > 0 && c.cpl !== null);
        let detail = `Chi ${fmtMoneyShort(MK.chiPhi)} cho ${fmtNum(MK.lead)} lead (TB ${fmtMoneyShort(MK.cpl || 0)}/lead).`;
        if (ch.length >= 2) {
            const sorted = [...ch].sort((a, b) => a.cpl - b.cpl);
            detail += ` Rẻ nhất ${sorted[0].name} ${fmtMoneyShort(sorted[0].cpl)}/lead, đắt nhất ${sorted[sorted.length - 1].name} ${fmtMoneyShort(sorted[sorted.length - 1].cpl)}/lead.`;
        }
        if (MK.roas !== null) detail += ` Doanh số từ khách do TTQC tạo: ${fmtMoneyShort(MK.revenueMkt)} (≈ ${fmtNum(MK.roas, 1)} đồng/1 đồng quảng cáo, khác kỳ nên chỉ tham khảo).`;
        push(MK.overBudget.length ? 'warning' : 'info', ['TGĐ', 'TPKD'], `Quảng cáo: ${fmtMoneyShort(MK.cpl || 0)}/lead · ${MK.campaigns.length} chiến dịch`,
            detail + (MK.overBudget.length ? ` ${MK.overBudget.length} chiến dịch vượt ngân sách: ${names(MK.overBudget, c => `${c.ten} ${fmtPct(c.budgetUse)}`, 3)}.` : ''),
            ch.length >= 2 ? 'Dồn ngân sách sang kênh có chi phí/lead thấp và tỷ lệ ra đơn tốt; dừng chiến dịch vượt ngân sách mà lead kém.' : null);
        if (MK.lead > 0 && MK.mktCreated < MK.lead * 0.5) {
            push('warning', ['TPKD'], `Lead báo cáo ${fmtNum(MK.lead)} nhưng chỉ ${MK.mktCreated} khách được TTQC tạo trên hệ thống`,
                'Phần lớn lead chưa được nhập vào Data_khach_hang nên không theo dõi được chuyển đổi và hoa hồng QC.',
                'TTQC nhập mọi lead vào Data khách hàng và chọn "Kinh doanh phụ trách" ngay khi bàn giao.');
        }
    }

    // 7. Chi phí bán hàng / doanh số
    if (O.revenue > 0 && O.costOfSales > 0) {
        const d = O.costRate !== null && O.costRatePrev !== null ? O.costRate - O.costRatePrev : null;
        push(d !== null && d > 0.01 ? 'warning' : 'info', ['TGĐ', 'Kế toán'], `Chi phí bán hàng ${fmtPct(O.costRate, 1)} doanh số`,
            `Hoa hồng KD ${fmtMoneyShort(O.hoaHong)} + hoa hồng QC ${fmtMoneyShort(O.hoaHongQC)} + quảng cáo ${fmtMoneyShort(O.adSpend)} = ${fmtMoneyShort(O.costOfSales)}. Kỳ trước ${fmtPct(O.costRatePrev, 1)}.`,
            d !== null && d > 0.01 ? 'Chi phí tăng nhanh hơn doanh số: kiểm tra chiến dịch quảng cáo kém hiệu quả và mức chiết khấu.' : null);
    }

    // 8. Hoa hồng cần đối soát
    const C = m.commission;
    if (C.missing.length) {
        const gap = C.missing.filter(o => o.chietKhau > 0 && o.chietKhau < 0.05);
        push('warning', ['Kế toán'], `${C.missing.length} đơn có doanh số nhưng hoa hồng = 0`,
            `Tổng doanh số ${fmtMoneyShort(sum(C.missing, o => o.revenue))}.${gap.length ? ` ${gap.length} đơn có chiết khấu trong khoảng 0–5%: công thức AppSheet "Ghi nhận giá trị thực ký" chưa có mức hoa hồng cho khoảng này nên trả về trống.` : ''}`,
            gap.length ? 'Thống nhất mức hoa hồng cho chiết khấu dưới 5% và bổ sung vào công thức; đối soát lại các đơn trong danh sách.' : 'Kiểm tra từng đơn trong danh sách Hoa hồng trước khi chốt lương.');
    }
    if (C.ckSuspect.length) {
        push('serious', ['Kế toán'], `${C.ckSuspect.length} đơn có "% chiết khấu" lớn hơn 1 (có thể nhập 5 thay vì 5%)`,
            'Công thức coi giá trị > 0,15 là chiết khấu trên 15% nên chỉ tính hoa hồng 0,05%.',
            'Sửa lại % chiết khấu các đơn này và đặt Valid_If cho cột %_Chiet_khau trong khoảng 0–1.');
    }

    // 9. Công việc được giao
    if (m.tasks.open.length || (O.viec && O.tyLeViec !== null && O.tyLeViec < 0.7)) {
        const old = m.tasks.open.filter(t => t.age > 14);
        push(old.length ? 'warning' : 'info', ['TPKD'], `${m.tasks.open.length} việc được giao chưa hoàn thành${O.tyLeViec !== null ? ` · hoàn thành ${fmtPct(O.tyLeViec)} đầu việc trong kỳ` : ''}`,
            old.length ? `${old.length} việc mở quá 14 ngày: ${names(old, t => `${t.label} – ${t.ten} (${t.age} ngày)`, 3)}.` : 'Các việc mở đều mới phát sinh.',
            'Rà trong giao ban tuần: đóng việc đã xong (nhập ngày hoàn thành) hoặc hỗ trợ việc bị vướng.');
    }

    // 10. Hỗ trợ kỹ thuật
    if (m.tech.count >= 3 && m.tech.slaRate !== null) {
        push(m.tech.slaRate < 0.8 ? 'warning' : 'good', ['TPKD'], `Kỹ thuật tiếp nhận yêu cầu bản vẽ trong ${RECEIVE_SLA_MIN} phút: ${fmtPct(m.tech.slaRate)}`,
            `${m.tech.count} yêu cầu cho ${m.tech.orders} đơn (TB ${fmtNum(m.tech.perOrder, 1)} lần/đơn). Thời gian tiếp nhận trung vị ${fmtNum(m.tech.medianReceive)} phút.${m.tech.pending ? ` ${m.tech.pending} yêu cầu chưa có file.` : ''}`,
            m.tech.slaRate < 0.8 ? 'Thống nhất người trực tiếp nhận yêu cầu; nếu số lần vẽ/đơn cao, chuẩn hóa thông tin khảo sát trước khi gửi yêu cầu.' : null);
    }

    // 11. Chấm công chờ duyệt
    if (m.attendance.choDuyet > 0) {
        push('info', ['Kế toán', 'TPKD'], `${m.attendance.choDuyet} công làm việc chưa được duyệt`,
            names(m.attendance.rows.filter(r => r.choDuyet), r => `${r.label} ${r.choDuyet}`, 5),
            'Quản lý duyệt chấm công trước kỳ tính lương để kế toán không phải tính lại.');
    }

    // 12. Thiết lập KPI
    if (DQ.nvNoKpi.length && m.hasKpi) push('info', ['TPKD'], `${DQ.nvNoKpi.length} nhân viên kinh doanh chưa được giao KPI trong kỳ`, DQ.nvNoKpi.join(', '), 'Bổ sung chỉ tiêu trong KPI_CHI_TIEU theo mã NV.');
    if (DQ.unmeasured.length) push('info', ['TPKD'], `${DQ.unmeasured.length} chỉ tiêu chưa đo tự động được`, names(DQ.unmeasured, u => u.name, 5),
        'Đặt tên chỉ tiêu theo các mục ở phần "Cách tính" (ví dụ "Số báo giá", "Lượt chăm sóc khách hàng") hoặc báo để bổ sung nguồn số liệu.');
    if (DQ.weightsMissing.length) push('info', ['TPKD'], `${DQ.weightsMissing.length} nhân viên có chỉ tiêu chưa nhập trọng số`, names(DQ.weightsMissing, x => x, 6), 'Điểm KPI đang tính bình quân đều các chỉ tiêu; nhập TRONG_SO để phản ánh đúng ưu tiên.');

    // 13. Dữ liệu
    if (DQ.nkZero.count) push('info', ['TGĐ', 'Kế toán'], `${DQ.nkZero.count} đơn nhôm kính đã duyệt có giá trị thực ký = 0`,
        `Giá trị trên hệ thống ${fmtMoneyShort(DQ.nkZero.value)}. Action "Ghi nhận giá trị thực ký" đang gán 0 cho nhóm NK/PKNK nên các đơn này không tính vào doanh số KPI.`,
        'Xác nhận đây là quy định (nhôm kính không tính KPI doanh số) hay cần sửa công thức.');
    if (DQ.ambiguousNames.length) push('info', ['TPKD'], 'Có tên nhân viên trùng nhau trên bảng chỉ lưu họ tên', DQ.ambiguousNames.join(', '),
        'Các dòng này được để riêng, không gán cho người nào. Khi bảng có thêm cột mã NV, báo cáo sẽ tự tách đúng.');
    if (DQ.missingSources.length) push('warning', ['TPKD'], 'Không đọc được một số bảng dữ liệu', DQ.missingSources.join(', '),
        'Kiểm tra tên sheet và quyền truy cập của tài khoản dịch vụ; các phần liên quan đang hiển thị trống.');

    const order = { critical: 0, serious: 1, warning: 2, info: 3, good: 4 };
    return out.sort((a, b) => order[a.level] - order[b.level]);
}

// ---------------------------------------------------------------------------
// Excel
// ---------------------------------------------------------------------------
async function buildExcel(m) {
    const wb = new exceljs.Workbook();
    wb.creator = 'Hệ thống báo cáo KPI phòng kinh doanh';
    wb.created = new Date();
    const P = m.period, O = m.overview;
    const scope = `${P.label}${P.inProgress ? ` (tính đến ${fmtDate(P.elapsedEnd)})` : ''} · ${m.nvFilter ? m.nvFilter.label : 'Toàn phòng kinh doanh'}`;
    const lfl = P.inProgress ? ' (cùng số ngày)' : '';
    const LVN = { critical: 'Nghiêm trọng', serious: 'Cần xử lý', warning: 'Lưu ý', info: 'Thông tin', good: 'Tốt' };

    // 1. Tổng quan
    const ov = [
        { name: 'Doanh số KPI (giá trị thực ký)', cur: O.revenue, prev: O.revenuePrev, fmt: 'money' },
        { name: 'Mục tiêu doanh số kỳ', cur: O.target || null, fmt: 'money' },
        { name: '% hoàn thành mục tiêu', cur: O.kpiPct, fmt: 'pct' },
        ...(P.inProgress ? [{ name: 'Dự báo cuối kỳ (theo tốc độ hiện tại)', cur: O.forecast, fmt: 'money' }, { name: 'Dự báo % hoàn thành', cur: O.forecastPct, fmt: 'pct' }] : []),
        { name: 'Điểm KPI bình quân', cur: O.avgScore, fmt: 'pct' },
        { name: 'Số nhân viên đạt KPI', cur: O.grades.dat, fmt: 'int' },
        { name: 'Số nhân viên gần đạt (85–99%)', cur: O.grades.ganDat, fmt: 'int' },
        { name: 'Số nhân viên dưới 85%', cur: O.grades.chuaDat + O.grades.khongDat, fmt: 'int' },
        { name: 'Số báo giá + đơn tạo', cur: O.baoGia, prev: O.baoGiaPrev, fmt: 'int' },
        { name: 'Tỷ lệ chốt', cur: O.tyLeChot, prev: O.tyLeChotPrev, fmt: 'pct', noDelta: true },
        { name: 'Lượt chăm sóc khách hàng', cur: O.chamSoc, prev: O.chamSocPrev, fmt: 'int' },
        { name: 'Khách hàng mới tạo', cur: O.khTao, prev: O.khTaoPrev, fmt: 'int' },
        { name: 'Khách mới phát sinh đơn', cur: O.khMoiMua, prev: O.khMoiMuaPrev, fmt: 'int' },
        { name: 'Bài đăng bán hàng', cur: O.baiDang, prev: O.baiDangPrev, fmt: 'int' },
        { name: 'Số lead quảng cáo', cur: O.lead, prev: O.leadPrev, fmt: 'int' },
        { name: 'Chi phí quảng cáo', cur: O.adSpend, fmt: 'money' },
        { name: 'Chi phí/lead', cur: O.cpl, fmt: 'money' },
        { name: 'Hoa hồng kinh doanh', cur: O.hoaHong, fmt: 'money' },
        { name: 'Hoa hồng quảng cáo', cur: O.hoaHongQC, fmt: 'money' },
        { name: 'Chi phí bán hàng / doanh số', cur: O.costRate, prev: O.costRatePrev, fmt: 'pct', noDelta: true },
        { name: 'Lịch hẹn chăm sóc quá hạn (hôm nay)', cur: O.henQuaHan, fmt: 'int' },
    ];
    const ws0 = addTableSheet(wb, 'Tổng quan', 'BÁO CÁO KPI PHÒNG KINH DOANH – TỔNG QUAN', scope, [
        { header: 'Chỉ tiêu', value: r => r.name },
        { header: 'Kỳ này', value: r => r.cur, fmt: 'money' },
        { header: `${P.prev.label}${lfl}`, value: r => (r.prev === undefined ? null : r.prev), fmt: 'money' },
        { header: 'Thay đổi', value: r => (r.noDelta || r.prev === undefined || r.prev === null ? null : pctChange(r.cur, r.prev)), fmt: 'pct' },
    ], ov);
    ov.forEach((k, i) => { const row = ws0.getRow(5 + i); [2, 3].forEach(c => { row.getCell(c).numFmt = XL_FMT[k.fmt]; }); });

    addTableSheet(wb, 'Nhận định & đề xuất', 'NHẬN ĐỊNH & ĐỀ XUẤT', scope, [
        { header: 'Mức độ', value: r => LVN[r.level] },
        { header: 'Dành cho', value: r => r.audience.join(', ') },
        { header: 'Nhận định', value: r => r.title },
        { header: 'Chi tiết', value: r => r.detail },
        { header: 'Đề xuất hành động', value: r => r.action || '' },
    ], m.insights, { orientation: 'landscape' });

    // 2. Bảng xếp hạng
    addTableSheet(wb, 'Xếp hạng KPI', 'BẢNG XẾP HẠNG KPI NHÂN VIÊN', scope, [
        { header: 'Hạng', value: r => r._i },
        { header: 'Nhân viên', value: r => r.label },
        { header: 'Bộ phận', value: r => r.boPhan },
        { header: P.inProgress ? 'Điểm KPI (dự báo)' : 'Điểm KPI', value: r => r.score, fmt: 'pct' },
        { header: 'Xếp loại', value: r => r.grade.label },
        { header: 'Doanh số', value: r => r.m.doanhSo, fmt: 'money', total: 'sum' },
        { header: 'Mục tiêu DS', value: r => (r.kpiDoanhSo ? r.kpiDoanhSo.target : null), fmt: 'money', total: 'sum' },
        { header: '% DS', value: r => (r.kpiDoanhSo ? r.kpiDoanhSo.pct : null), fmt: 'pct' },
        { header: 'Số đơn', value: r => r.m.soDon, fmt: 'int', total: 'sum' },
        { header: 'Báo giá tạo', value: r => r.m.baoGia, fmt: 'int', total: 'sum' },
        { header: 'Tỷ lệ chốt', value: r => r.tyLeChot, fmt: 'pct' },
        { header: 'Chăm sóc', value: r => r.m.chamSoc, fmt: 'int', total: 'sum' },
        { header: 'KH mới tạo', value: r => r.m.khTao, fmt: 'int', total: 'sum' },
        { header: 'KH mới mua', value: r => r.m.khMoiMua, fmt: 'int', total: 'sum' },
        { header: 'Bài đăng', value: r => r.m.baiDang, fmt: 'int', total: 'sum' },
        { header: 'Lead', value: r => r.m.lead, fmt: 'int', total: 'sum' },
        { header: 'Hẹn quá hạn', value: r => r.henQuaHan, fmt: 'int', total: 'sum' },
        { header: 'Chẩn đoán', value: r => (r.diagnosis ? r.diagnosis.label : '') },
    ], m.rows.map((r, i) => ({ ...r, _i: i + 1 })), { orientation: 'landscape' });

    const wsKpi = addTableSheet(wb, 'Chỉ tiêu chi tiết', 'CHI TIẾT CHỈ TIÊU KPI THEO NHÂN VIÊN', scope, [
        { header: 'Nhân viên', value: r => r.label },
        { header: 'Chỉ tiêu (KPI_CHI_TIEU)', value: r => r.ten },
        { header: 'Đo bằng', value: r => r.metricLabel || 'Chưa đo tự động' },
        { header: 'Mục tiêu kỳ', value: r => r.target, fmt: 'num1' },
        { header: 'Thực hiện', value: r => r.actual, fmt: 'num1' },
        { header: '% hoàn thành', value: r => r.pct, fmt: 'pct' },
        ...(P.inProgress ? [{ header: 'Dự báo %', value: r => r.forecastPct, fmt: 'pct' }] : []),
        { header: 'Trọng số', value: r => r.weight, fmt: 'pct' },
        { header: `Điểm (tối đa ${fmtPct(KPI_CAP)})`, value: r => r.score, fmt: 'pct' },
    ], m.kpiItems, { orientation: 'landscape', note: 'Mục tiêu đặt theo tháng/quý/năm được phân bổ theo số ngày giao nhau với kỳ báo cáo.' });
    // định dạng mục tiêu/thực hiện theo loại chỉ tiêu (tiền / tỷ lệ / số lượng)
    m.kpiItems.forEach((it, i) => {
        const f = it.kind === 'rate' ? XL_FMT.pct : it.money ? XL_FMT.money : XL_FMT.num1;
        const row = wsKpi.getRow(6 + i);
        [4, 5].forEach(c => { row.getCell(c).numFmt = f; });
    });

    // 3. Nhịp hoạt động
    addTableSheet(wb, 'Nhịp hoạt động', `NHỊP HOẠT ĐỘNG ${P.ky === 'thang' ? 'THEO TUẦN' : 'THEO THÁNG'}`, scope, [
        { header: P.ky === 'thang' ? 'Tuần' : 'Tháng', value: r => r.label + (r.partial ? ' (đang chạy)' : '') },
        { header: 'Lượt chăm sóc', value: r => r.chamSoc, fmt: 'int', total: 'sum' },
        { header: 'Báo giá + đơn tạo', value: r => r.baoGia, fmt: 'int', total: 'sum' },
        { header: 'Đơn ghi nhận doanh số', value: r => r.chot, fmt: 'int', total: 'sum' },
        { header: 'Doanh số', value: r => r.doanhSo, fmt: 'money', total: 'sum' },
    ], m.trend.filter(b => !b.future));

    // 4. Chăm sóc & khách hàng
    addTableSheet(wb, 'Hẹn quá hạn', `LỊCH HẸN CHĂM SÓC QUÁ HẠN (tại ${fmtDate(m.today)})`, scope, [
        { header: 'Khách hàng', value: r => r.khTen },
        { header: 'Mã KH (SĐT)', value: r => r.khId },
        { header: 'Nhân viên', value: r => r.label },
        { header: 'Lần chăm sóc cuối', value: r => r.ngay, fmt: 'date' },
        { header: 'Ngày hẹn', value: r => r.ngayHen, fmt: 'date' },
        { header: 'Số ngày trễ', value: r => r.late, fmt: 'int' },
        { header: 'Kết quả lần trước', value: r => r.ketQua },
        { header: 'Bước tiếp theo', value: r => r.buocTiep },
    ], m.care.overdue, { orientation: 'landscape' });
    addTableSheet(wb, 'Chăm sóc KH', 'CHĂM SÓC KHÁCH HÀNG THEO HÌNH THỨC VÀ KẾT QUẢ', scope, [
        { header: 'Nhóm', value: r => r.group },
        { header: 'Giá trị', value: r => r.name },
        { header: 'Số lượt', value: r => r.count, fmt: 'int' },
        { header: 'Tỷ trọng', value: r => r.share, fmt: 'pct' },
    ], [...m.care.byHinhThuc.map(x => ({ ...x, group: 'Hình thức liên hệ' })), ...m.care.byKetQua.map(x => ({ ...x, group: 'Kết quả' }))]);
    addTableSheet(wb, 'Khách mới tạo', 'KHÁCH HÀNG MỚI TẠO TRONG KỲ', scope, [
        { header: 'Ngày tạo', value: r => r.ngayTao, fmt: 'date' },
        { header: 'Khách hàng', value: r => r.ten },
        { header: 'Mã KH (SĐT)', value: r => r.id },
        { header: 'Loại', value: r => r.loai },
        { header: 'Tỉnh', value: r => r.tinh },
        { header: 'Nguồn', value: r => r.nguon },
        { header: 'Người tạo', value: r => r.creatorLabel },
        { header: 'KD phụ trách', value: r => r.ownerLabel },
        { header: 'Lên báo giá/đơn', value: r => (r.converted ? 'Có' : '') },
        { header: 'Đã chốt', value: r => (r.won ? 'Có' : '') },
    ], m.customers.created, { orientation: 'landscape' });
    addTableSheet(wb, 'Khách bàn giao', 'KHÁCH ĐƯỢC BÀN GIAO CHO NHÂN VIÊN KINH DOANH', scope, [
        { header: 'Nhân viên nhận', value: r => r.label },
        { header: 'Số khách nhận', value: r => r.received, fmt: 'int', total: 'sum' },
        { header: 'Trong đó từ TTQC', value: r => r.fromMkt, fmt: 'int', total: 'sum' },
        { header: 'Lên báo giá/đơn', value: r => r.converted, fmt: 'int', total: 'sum' },
        { header: 'Đã chốt (đơn duyệt)', value: r => r.won, fmt: 'int', total: 'sum' },
        { header: 'Tỷ lệ chốt', value: r => r.rate, fmt: 'pct' },
        { header: 'Doanh số trong kỳ', value: r => r.revenue, fmt: 'money', total: 'sum' },
    ], m.customers.handover);

    // 5. Marketing
    addTableSheet(wb, 'Chiến dịch QC', 'KẾT QUẢ CHIẾN DỊCH QUẢNG CÁO', scope, [
        { header: 'Mã', value: r => r.ma },
        { header: 'Chiến dịch', value: r => r.ten },
        { header: 'Kênh', value: r => r.kenh },
        { header: 'Người phụ trách', value: r => r.label },
        { header: 'Chi phí trong kỳ', value: r => r.chiPhi, fmt: 'money', total: 'sum' },
        { header: 'Lead trong kỳ', value: r => r.lead, fmt: 'int', total: 'sum' },
        { header: 'Chi phí/lead', value: r => r.cpl, fmt: 'money' },
        { header: 'Ngân sách dự kiến', value: r => r.duKien, fmt: 'money', total: 'sum' },
        { header: 'Chi phí lũy kế', value: r => r.chiPhiTong, fmt: 'money', total: 'sum' },
        { header: '% ngân sách', value: r => r.budgetUse, fmt: 'pct' },
    ], m.marketing.campaigns, { orientation: 'landscape' });
    addTableSheet(wb, 'Kênh & bài đăng', 'HIỆU QUẢ THEO KÊNH VÀ BÀI ĐĂNG BÁN HÀNG', scope, [
        { header: 'Nhóm', value: r => r.group },
        { header: 'Kênh', value: r => r.name },
        { header: 'Chi phí', value: r => r.chiPhi, fmt: 'money' },
        { header: 'Lead', value: r => r.lead, fmt: 'int' },
        { header: 'Chi phí/lead', value: r => r.cpl, fmt: 'money' },
        { header: 'Số bài đăng', value: r => r.soBai, fmt: 'int' },
    ], [...m.marketing.byChannel.map(x => ({ ...x, group: 'Quảng cáo' })), ...m.marketing.posts.map(x => ({ ...x, group: 'Bài đăng', chiPhi: null, lead: null, cpl: null }))]);

    // 6. Hoa hồng
    addTableSheet(wb, 'Hoa hồng', 'TỔNG HỢP HOA HỒNG KINH DOANH & QUẢNG CÁO', scope, [
        { header: 'Nhân viên', value: r => r.label },
        { header: 'Doanh số', value: r => r.doanhSo, fmt: 'money', total: 'sum' },
        { header: 'Hoa hồng KD', value: r => r.hoaHong, fmt: 'money', total: 'sum' },
        { header: 'Tỷ lệ HH/DS', value: r => r.rate, fmt: 'pct' },
        { header: 'Hoa hồng QC (người tạo khách)', value: r => r.hoaHongQC, fmt: 'money', total: 'sum' },
        { header: 'Tổng hoa hồng', value: r => r.tong, fmt: 'money', total: 'sum' },
    ], m.commission.rows, { note: 'Hoa hồng KD = cột Hoa_hong_duoc_huong; hoa hồng QC = cột Hoa_hong_quang_cao_TT, ghi cho người tạo khách (bộ phận TTQC). Theo ngày phê duyệt đơn.' });
    addTableSheet(wb, 'Đối soát hoa hồng', 'ĐƠN CẦN ĐỐI SOÁT HOA HỒNG', scope, [
        { header: 'Mã đơn', value: r => r.maDH },
        { header: 'Ngày duyệt', value: r => r.ngayDuyet, fmt: 'date' },
        { header: 'Khách hàng', value: r => r.khTen },
        { header: 'Nhân viên', value: r => r.label },
        { header: 'Doanh số', value: r => r.revenue, fmt: 'money', total: 'sum' },
        { header: '% chiết khấu', value: r => r.chietKhau, fmt: 'num1' },
        { header: 'Hoa hồng hệ thống', value: r => r.hoaHong, fmt: 'money' },
        { header: 'Vấn đề', value: r => r.lyDo },
    ], [...m.commission.missing, ...m.commission.ckSuspect.map(o => ({ ...o, lyDo: '% chiết khấu > 1 (nhập sai đơn vị?)' }))], { orientation: 'landscape' });

    // 7. Công việc, kỹ thuật, chấm công
    addTableSheet(wb, 'Công việc được giao', 'CÔNG VIỆC ĐƯỢC GIAO THEO NHÂN VIÊN', scope, [
        { header: 'Nhân viên', value: r => r.label },
        { header: 'Số việc giao', value: r => r.viec, fmt: 'int', total: 'sum' },
        { header: 'Việc hoàn thành', value: r => r.xong, fmt: 'int', total: 'sum' },
        { header: 'Đầu việc', value: r => r.dong, fmt: 'int', total: 'sum' },
        { header: 'Đầu việc xong', value: r => r.dongXong, fmt: 'int', total: 'sum' },
        { header: 'Tỷ lệ hoàn thành', value: r => r.rate, fmt: 'pct' },
        { header: 'Đang mở (hôm nay)', value: r => r.open, fmt: 'int', total: 'sum' },
    ], m.tasks.rows);
    addTableSheet(wb, 'Việc đang mở', `VIỆC ĐƯỢC GIAO CHƯA HOÀN THÀNH (${OPEN_TASK_LOOKBACK_DAYS} ngày gần nhất)`, `Tại ${fmtDate(m.today)} · ${m.nvFilter ? m.nvFilter.label : 'Toàn phòng'}`, [
        { header: 'Mã việc', value: r => r.ma },
        { header: 'Ngày giao', value: r => r.ngayTao, fmt: 'date' },
        { header: 'Số ngày', value: r => r.age, fmt: 'int' },
        { header: 'Người nhận', value: r => r.label },
        { header: 'Người giao', value: r => r.giver },
        { header: 'Nhóm', value: r => r.nhom },
        { header: 'Công việc', value: r => r.ten },
        { header: 'Đầu việc xong', value: r => `${r.linesDone}/${r.lines}` },
        { header: 'Ghi chú', value: r => r.ghiChu },
    ], m.tasks.open, { orientation: 'landscape' });
    addTableSheet(wb, 'Hỗ trợ kỹ thuật', 'HỖ TRỢ KỸ THUẬT – YÊU CẦU BẢN VẼ', scope, [
        { header: 'Nhóm', value: r => r.group },
        { header: 'Tên', value: r => r.name || r.label },
        { header: 'Số yêu cầu', value: r => r.count, fmt: 'int' },
        { header: 'Số đơn', value: r => r.orders, fmt: 'int' },
        { header: `Tiếp nhận ≤ ${RECEIVE_SLA_MIN} phút`, value: r => r.slaRate, fmt: 'pct' },
        { header: 'Tiếp nhận (phút, trung vị)', value: r => r.medianReceive, fmt: 'num1' },
        { header: 'Hoàn thành (giờ, trung vị)', value: r => r.medianDoneHours, fmt: 'num1' },
        { header: 'Chưa có file', value: r => r.pending, fmt: 'int' },
    ], [...m.tech.byKyThuat.map(x => ({ ...x, group: 'Kỹ thuật phụ trách' })), ...m.tech.byRequester.map(x => ({ ...x, group: 'NVKD yêu cầu' }))], { orientation: 'landscape' });
    addTableSheet(wb, 'Chấm công', 'NGÀY CÔNG NHÂN VIÊN KINH DOANH', scope, [
        { header: 'Nhân viên', value: r => r.label },
        { header: 'Ngày làm việc', value: r => r.ngayCong, fmt: 'int', total: 'sum' },
        { header: 'Ngày khảo sát công trình', value: r => r.khaoSat, fmt: 'int', total: 'sum' },
        { header: 'Ngày làm tại văn phòng', value: r => r.vanPhong, fmt: 'int', total: 'sum' },
        { header: 'Ngày nghỉ', value: r => r.nghi, fmt: 'int', total: 'sum' },
        { header: 'Công chờ duyệt', value: r => r.choDuyet, fmt: 'int', total: 'sum' },
    ], m.attendance.rows);

    return wb;
}

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------
function chartPayload(m) {
    return {
        ky: m.period.ky,
        trend: m.trend.map(b => ({ label: b.label, chamSoc: b.chamSoc, baoGia: b.baoGia, chot: b.chot, partial: !!b.partial })),
        scores: m.rows.filter(r => r.score !== null).map(r => ({ label: r.label, score: r.score, grade: r.grade.label })),
        cap: KPI_CAP,
    };
}

function viewLocals(m) {
    return {
        m,
        fmt: { money: fmtMoney, short: fmtMoneyShort, pct: fmtPct, delta: fmtDelta, date: fmtDate, num: fmtNum },
        qs: (extra) => buildQuery(m.filters, extra),
        chartJson: JSON.stringify(chartPayload(m)).replace(/</g, '\\u003c'),
    };
}

export function registerBaoCaoKPI(app, { sheets, spreadsheetIds }) {
    app.get('/baocao-kpi-phong-kinh-doanh', async (req, res) => {
        try {
            const data = await loadData(sheets, spreadsheetIds, { refresh: req.query.refresh === '1' });
            const m = buildReport(data, req.query);
            res.render('BaocaoKPIphongkinhdoanh', viewLocals(m));
        } catch (error) {
            console.error('❌ Lỗi khi lập báo cáo KPI:', error);
            res.status(500).send('Lỗi server khi lập báo cáo KPI: ' + (error.message || error));
        }
    });

    app.get('/export-excel-kpi', async (req, res) => {
        try {
            const data = await loadData(sheets, spreadsheetIds);
            const m = buildReport(data, req.query);
            const wb = await buildExcel(m);
            const who = m.nvFilter ? `_${m.nvFilter.label}` : '';
            const fileName = `Bao_cao_KPI_kinh_doanh_${m.period.label.replace(/[ /]/g, '_')}${who}.xlsx`;
            res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
            res.setHeader('Content-Disposition', `attachment; filename="bao_cao_kpi.xlsx"; filename*=UTF-8''${encodeURIComponent(fileName)}`);
            await wb.xlsx.write(res);
            res.end();
        } catch (error) {
            console.error('❌ Lỗi khi xuất Excel báo cáo KPI:', error);
            res.status(500).send('Lỗi khi xuất file Excel: ' + (error.message || error));
        }
    });
}

// Xuất thêm để kiểm thử
export { buildReport, buildExcel, viewLocals, matchMetric, parseWeight, parseThangNam, trendBuckets };
