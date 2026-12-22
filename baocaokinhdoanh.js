// baocaokinhdoanh.js
// Báo cáo kinh doanh quản trị: GET /baocaokinhdoanh (trang web) và GET /export/baocaokinhdoanh (Excel).
//
// Định nghĩa số liệu (thống nhất toàn báo cáo):
//  - Doanh số  = Gia_tri_don_hang_thuc_ky (BR) của đơn có Tinh_trang_tao_don = "Đơn hàng",
//                không bị "Hủy đơn" (Tien_trinh_tiep_nhan), không "Không phê duyệt",
//                ghi nhận theo Ngay_phe_duyet (AP).
//  - Nhân viên = Ma_nguoi_tao (D) – khớp KPI_CHI_TIEU theo MA_NV (không theo họ tên).
//  - Báo giá   = dòng Don_hang có Tinh_trang_tao_don = "Báo giá"; giá trị = Tong_tien_don_hang (BE).
//  - So sánh   = cùng số ngày (like-for-like) khi kỳ đang chạy.

import exceljs from 'exceljs';
import { fitSheetForPrint } from './helpers/excelPrint.js';

// ---------------------------------------------------------------------------
// Cột (index 0-based) – theo cấu trúc bảng trên AppSheet
// ---------------------------------------------------------------------------
const DH = {
    ngayTao: 1, nguoiTao: 2, maNguoiTao: 3, maDH: 6, khId: 7, loaiKh: 8, tenKh: 9, tinh: 12,
    nguonKh: 25, maNhomSP: 26, nhomSX: 27, loaiDon: 28, tienTrinh: 35, tinhTrangTao: 38,
    pheDuyet: 39, ngayDuyet: 41, ngayTiepNhan: 47, ngayChot: 48, giaTriHeThong: 56, lyDoHuy: 57,
    congNo: 59, giaiTrinhCongNo: 61, ngayXongCongNo: 62, hanCongNo: 63, giaTriThucKy: 69,
};
const PVC = { maDH: 1, nhomSP: 5, thanhTien: 27 };
const NK = { maDH: 1, nhomSP: 6, thanhTien: 19 };
const KPI = { maKpi: 1, tenKpi: 2, maNV: 5, hoTen: 6, mucTieu: 10, batDau: 14, ketThuc: 15, tinhTrang: 16 };

const PVC_GROUPS = {
    'PVCTCGC': 'PVC tiêu chuẩn', 'PVCTCTM': 'PVC tiêu chuẩn',
    'PVCKLGC': 'PVC khổ lớn', 'PVCKLTM': 'PVC khổ lớn',
    'PVCCTĐ (ESD)': 'PVC chống tĩnh điện (ESD)',
    'Vật tư phụ PVC': 'Vật tư phụ PVC', 'HDOOR': 'Cửa HDOOR', 'PKHDOOR': 'Cửa HDOOR',
    'Quạt': 'Quạt - Đèn', 'Đèn': 'Quạt - Đèn', 'PKDEN': 'Quạt - Đèn', 'PKQUAT': 'Quạt - Đèn',
    'BPVCKL': 'Bạt PVC', 'SLCGC': 'Silicon', 'VREMTD': 'Rèm VREMTD/VREMTO', 'VREMTO': 'Rèm VREMTD/VREMTO',
    'Vật tư phụ': 'Vật tư phụ', 'KHAC': 'Khác', 'Nhân công': 'Nhân công', 'Vận chuyển': 'Vận chuyển',
};
const NK_GROUPS = {
    'NK': 'Nhôm kính', 'Nhôm': 'Nhôm kính', 'PK': 'Phụ kiện & VTP nhôm kính',
    'Vật tư phụ nhôm kính': 'Phụ kiện & VTP nhôm kính', 'Nhân công': 'Nhân công',
};

const PIPELINE_ACTIVE_DAYS = 60;   // báo giá quá 60 ngày coi là "treo"
const DORMANT_DAYS = 90;           // khách không phát sinh đơn > 90 ngày
const LOOKBACK_DAYS = 365;         // ...nhưng có mua trong 12 tháng gần nhất
const PAGE_SIZE = 20;
const CACHE_TTL_MS = 2 * 60 * 1000;

// ---------------------------------------------------------------------------
// Tiện ích
// ---------------------------------------------------------------------------
const norm = (v) => (v === null || v === undefined ? '' : String(v)).normalize('NFC').trim().replace(/\s+/g, ' ').toLowerCase();
const str = (v) => (v === null || v === undefined ? '' : String(v)).normalize('NFC').trim();

function toNumber(v) {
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
function toDate(v) {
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

const addDays = (d, n) => new Date(d.getFullYear(), d.getMonth(), d.getDate() + n);
const dayDiff = (a, b) => Math.round((b - a) / 86400000);
const inRange = (d, s, e) => !!d && d >= s && d <= e;
const minDate = (a, b) => (a < b ? a : b);
const fmtDate = (d) => (d ? `${String(d.getDate()).padStart(2, '0')}/${String(d.getMonth() + 1).padStart(2, '0')}/${d.getFullYear()}` : '');

function todayVN() {
    const s = new Intl.DateTimeFormat('en-CA', { timeZone: 'Asia/Ho_Chi_Minh', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date());
    const [y, m, d] = s.split('-').map(Number);
    return new Date(y, m - 1, d);
}

const pctChange = (cur, base) => (base > 0 ? (cur - base) / base : null);
const ratio = (a, b) => (b > 0 ? a / b : null);

function fmtMoney(v) {
    return Math.round(v || 0).toLocaleString('vi-VN');
}
function fmtMoneyShort(v) {
    const a = Math.abs(v || 0);
    if (a >= 1e9) return `${(v / 1e9).toLocaleString('vi-VN', { maximumFractionDigits: 2 })} tỷ`;
    if (a >= 1e6) return `${(v / 1e6).toLocaleString('vi-VN', { maximumFractionDigits: 1 })} tr`;
    return `${fmtMoney(v)} đ`;
}
function fmtPct(r, digits = 0) {
    if (r === null || r === undefined || !Number.isFinite(r)) return '–';
    return `${(r * 100).toLocaleString('vi-VN', { maximumFractionDigits: digits, minimumFractionDigits: 0 })}%`;
}
function fmtDelta(r) {
    if (r === null || r === undefined || !Number.isFinite(r)) return '–';
    const sign = r > 0 ? '+' : r < 0 ? '−' : '±';
    return `${sign}${(Math.abs(r) * 100).toLocaleString('vi-VN', { maximumFractionDigits: 0 })}%`;
}

// ---------------------------------------------------------------------------
// Đọc dữ liệu (1 lần gọi batchGet + KPI riêng), cache ngắn hạn
// ---------------------------------------------------------------------------
let cache = null;

async function loadData(sheets, spreadsheetId, { refresh = false } = {}) {
    if (!refresh && cache && Date.now() - cache.at < CACHE_TTL_MS) return cache.data;

    const opts = { valueRenderOption: 'UNFORMATTED_VALUE', dateTimeRenderOption: 'SERIAL_NUMBER' };
    const res = await sheets.spreadsheets.values.batchGet({
        spreadsheetId,
        ranges: ['Don_hang!A:BS', 'Don_hang_PVC_ct!A:AV', 'Don_hang_nk_ct!A:Z'],
        ...opts,
    });
    const [dh, pvc, nk] = (res.data.valueRanges || []).map(r => (r.values || []).slice(1));

    let kpi = [];
    try {
        const k = await sheets.spreadsheets.values.get({ spreadsheetId, range: 'KPI_CHI_TIEU!A:R', ...opts });
        kpi = (k.data.values || []).slice(1);
    } catch (e) {
        console.warn('⚠️ Không đọc được KPI_CHI_TIEU:', e.message || e);
    }

    const data = { dh: dh || [], pvc: pvc || [], nk: nk || [], kpi, loadedAt: new Date() };
    cache = { at: Date.now(), data };
    return data;
}

// ---------------------------------------------------------------------------
// Chuẩn hoá dữ liệu
// ---------------------------------------------------------------------------
function parseOrders(rows) {
    const orders = [];
    for (const r of rows) {
        const maDH = str(r[DH.maDH]);
        if (!maDH) continue;
        const status = norm(r[DH.tinhTrangTao]);
        const tienTrinh = norm(r[DH.tienTrinh]);
        const pheDuyet = norm(r[DH.pheDuyet]);
        const maNhomSP = str(r[DH.maNhomSP]);
        const nvMa = str(r[DH.maNguoiTao]);
        const nvTen = str(r[DH.nguoiTao]);
        const o = {
            maDH,
            ngayTao: toDate(r[DH.ngayTao]),
            nvKey: nvMa || nvTen || '(chưa rõ)',
            nvMa, nvTen: nvTen || nvMa || '(chưa rõ)',
            khId: str(r[DH.khId]),
            khTen: str(r[DH.tenKh]) || str(r[DH.khId]) || '(chưa rõ khách)',
            loaiKh: str(r[DH.loaiKh]) || 'Chưa phân loại',
            tinh: str(r[DH.tinh]) || 'Chưa rõ',
            maNhomSP,
            mang: (maNhomSP === 'NK' || maNhomSP === 'PKNK') ? 'nhom' : 'nhua',
            loaiDon: str(r[DH.loaiDon]),
            isOrder: status === 'đơn hàng',
            isQuote: status === 'báo giá',
            isCancelled: tienTrinh === 'hủy đơn' || tienTrinh === 'hủy',
            isRejected: pheDuyet === 'không phê duyệt',
            ngayDuyet: toDate(r[DH.ngayDuyet]),
            ngayTiepNhan: toDate(r[DH.ngayTiepNhan]),
            ngayChot: toDate(r[DH.ngayChot]),
            giaTriHeThong: toNumber(r[DH.giaTriHeThong]),
            giaTriThucKy: toNumber(r[DH.giaTriThucKy]),
            lyDoHuy: str(r[DH.lyDoHuy]),
            congNo: toNumber(r[DH.congNo]),
            hanCongNo: toDate(r[DH.hanCongNo]),
            ngayXongCongNo: toDate(r[DH.ngayXongCongNo]),
            giaiTrinhCongNo: str(r[DH.giaiTrinhCongNo]),
        };
        o.isValidOrder = o.isOrder && !o.isCancelled && !o.isRejected;
        o.isRevenue = o.isValidOrder && !!o.ngayDuyet && o.giaTriThucKy > 0;
        o.revenue = o.isRevenue ? o.giaTriThucKy : 0;
        o.ngayHuy = o.ngayTiepNhan || o.ngayDuyet || o.ngayTao;
        orders.push(o);
    }
    return orders;
}

function parseKpi(rows) {
    return rows
        .filter(r => norm(r[KPI.tenKpi]) === 'doanh số bán hàng' && norm(r[KPI.tinhTrang]) === 'áp dụng')
        .map(r => ({
            maNV: str(r[KPI.maNV]), hoTen: str(r[KPI.hoTen]), mucTieu: toNumber(r[KPI.mucTieu]),
            batDau: toDate(r[KPI.batDau]), ketThuc: toDate(r[KPI.ketThuc]),
        }))
        .filter(k => k.mucTieu > 0 && k.batDau && k.ketThuc && k.ketThuc >= k.batDau);
}

// Chỉ tiêu của 1 nhân viên (hoặc cả phòng) trong khoảng [s, e]: phân bổ theo số ngày giao nhau
function kpiTarget(kpis, nv, s, e) {
    let total = 0;
    for (const k of kpis) {
        if (nv && !(k.maNV ? k.maNV === nv.key : norm(k.hoTen) === norm(nv.ten))) continue;
        const os = k.batDau > s ? k.batDau : s;
        const oe = k.ketThuc < e ? k.ketThuc : e;
        if (oe < os) continue;
        total += k.mucTieu * (dayDiff(os, oe) + 1) / (dayDiff(k.batDau, k.ketThuc) + 1);
    }
    return total;
}

// ---------------------------------------------------------------------------
// Kỳ báo cáo
// ---------------------------------------------------------------------------
function periodRange(ky, year, idx) {
    if (ky === 'thang') return [new Date(year, idx - 1, 1), new Date(year, idx, 0)];
    if (ky === 'quy') return [new Date(year, (idx - 1) * 3, 1), new Date(year, idx * 3, 0)];
    return [new Date(year, 0, 1), new Date(year, 11, 31)];
}
function periodLabel(ky, year, idx) {
    if (ky === 'thang') return `Tháng ${idx}/${year}`;
    if (ky === 'quy') return `Quý ${idx}/${year}`;
    return `Năm ${year}`;
}

function resolvePeriod(q, today) {
    const ky = ['thang', 'quy', 'nam'].includes(q.ky) ? q.ky : 'thang';
    const year = parseInt(q.nam, 10) || today.getFullYear();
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

    return {
        ky, year, idx, start, end, elapsedEnd, elapsedDays, totalDays, inProgress,
        isFuture: start > today,
        label: periodLabel(ky, year, idx),
        prev: { label: periodLabel(ky, pYear, pIdx), range: lfl(pStart, pEnd) },
        yoy: { label: periodLabel(ky, year - 1, idx), range: lfl(yStart, yEnd) },
        timeShare: elapsedDays / totalDays,
    };
}

// ---------------------------------------------------------------------------
// Dựng báo cáo
// ---------------------------------------------------------------------------
function buildReport(data, query = {}, today = todayVN()) {
    const allOrders = parseOrders(data.dh);
    const kpis = parseKpi(data.kpi);

    // Trùng họ tên (khác mã NV): hiển thị kèm mã để không nhầm người
    const keysByName = new Map();
    for (const o of allOrders) {
        const n = norm(o.nvTen);
        if (!keysByName.has(n)) keysByName.set(n, new Set());
        keysByName.get(n).add(o.nvKey);
    }
    for (const o of allOrders) {
        if (o.nvMa && keysByName.get(norm(o.nvTen)).size > 1) o.nvTen = `${o.nvTen} (${o.nvMa})`;
    }
    const P = resolvePeriod(query, today);

    // Danh sách nhân viên cho bộ lọc (có phát sinh trong 2 năm gần nhất)
    const nvMap = new Map();
    const since = new Date(today.getFullYear() - 2, 0, 1);
    for (const o of allOrders) {
        if ((o.ngayTao && o.ngayTao >= since) || (o.ngayDuyet && o.ngayDuyet >= since)) {
            if (!nvMap.has(o.nvKey)) nvMap.set(o.nvKey, { key: o.nvKey, ten: o.nvTen });
        }
    }
    const nhanVienList = [...nvMap.values()].sort((a, b) => a.ten.localeCompare(b.ten, 'vi'));
    const nvFilter = query.nv && nvMap.has(query.nv) ? nvMap.get(query.nv) : null;
    const mang = ['nhua', 'nhom'].includes(query.mang) ? query.mang : 'all';
    const kpiApplicable = mang === 'all' && kpis.length > 0;

    const orders = allOrders.filter(o => (!nvFilter || o.nvKey === nvFilter.key) && (mang === 'all' || o.mang === mang));
    const revenueOrders = orders.filter(o => o.isRevenue);

    const sumRev = (s, e, list = revenueOrders) => {
        let v = 0, n = 0, nhua = 0, nhom = 0;
        for (const o of list) {
            if (!inRange(o.ngayDuyet, s, e)) continue;
            v += o.revenue; n++;
            if (o.mang === 'nhom') nhom += o.revenue; else nhua += o.revenue;
        }
        return { value: v, count: n, avg: n ? v / n : 0, nhua, nhom };
    };

    const cur = sumRev(P.start, P.elapsedEnd);
    const prev = sumRev(...P.prev.range);
    const yoy = sumRev(...P.yoy.range);

    // KPI kỳ
    const target = kpiApplicable ? kpiTarget(kpis, nvFilter, P.start, P.end) : 0;
    const forecast = P.inProgress && P.elapsedDays > 0 ? cur.value / P.elapsedDays * P.totalDays : cur.value;
    const remainingDays = Math.max(0, dayDiff(P.elapsedEnd, P.end));
    const neededPerDay = target > cur.value && remainingDays > 0 ? (target - cur.value) / remainingDays : 0;

    // Khách hàng: ngày mua đầu tiên (toàn công ty, mọi mảng) để xác định khách mới
    const firstBuy = new Map();
    for (const o of allOrders) {
        if (!o.isRevenue || !o.khId) continue;
        const f = firstBuy.get(o.khId);
        if (!f || o.ngayDuyet < f) firstBuy.set(o.khId, o.ngayDuyet);
    }
    const newCustomers = (s, e) => {
        const set = new Set();
        for (const o of revenueOrders) if (o.khId && inRange(o.ngayDuyet, s, e) && +firstBuy.get(o.khId) === +o.ngayDuyet) set.add(o.khId);
        return set;
    };
    const khMoi = newCustomers(P.start, P.elapsedEnd);
    const khMoiPrev = newCustomers(...P.prev.range);

    // Tỷ lệ chốt: báo giá/đơn TẠO trong kỳ -> bao nhiêu thành đơn hợp lệ
    const conversion = (s, e, list = orders) => {
        let created = 0, won = 0, createdValue = 0, wonValue = 0;
        const cycles = [];
        for (const o of list) {
            if (!(o.isOrder || o.isQuote) || !inRange(o.ngayTao, s, e)) continue;
            created++; createdValue += o.giaTriHeThong;
            if (o.isValidOrder) {
                won++; wonValue += o.giaTriThucKy || o.giaTriHeThong;
                if (o.ngayChot && o.ngayChot >= o.ngayTao) cycles.push(dayDiff(o.ngayTao, o.ngayChot));
            }
        }
        return { created, won, rate: ratio(won, created), createdValue, wonValue, cycleAvg: cycles.length ? cycles.reduce((a, b) => a + b, 0) / cycles.length : null };
    };
    const conv = conversion(P.start, P.elapsedEnd);
    const convPrev = conversion(...P.prev.range);

    // Báo giá đang mở (ảnh chụp tại hôm nay)
    const AGE_BUCKETS = [[0, 7, '0–7 ngày'], [8, 15, '8–15 ngày'], [16, 30, '16–30 ngày'], [31, 60, '31–60 ngày'], [61, Infinity, 'Trên 60 ngày (treo)']];
    const openQuotes = orders
        .filter(o => o.isQuote && !o.isCancelled && !o.isRejected && o.ngayTao)
        .map(o => ({ ...o, age: dayDiff(o.ngayTao, today) }))
        .sort((a, b) => b.giaTriHeThong - a.giaTriHeThong);
    const quoteBuckets = AGE_BUCKETS.map(([lo, hi, label]) => {
        const list = openQuotes.filter(q => q.age >= lo && q.age <= hi);
        return { label, count: list.length, value: list.reduce((s, q) => s + q.giaTriHeThong, 0), stale: lo > PIPELINE_ACTIVE_DAYS };
    });
    const activeQuotes = openQuotes.filter(q => q.age <= PIPELINE_ACTIVE_DAYS);
    const staleQuotes = openQuotes.filter(q => q.age > PIPELINE_ACTIVE_DAYS);
    const pipelineValue = activeQuotes.reduce((s, q) => s + q.giaTriHeThong, 0);

    // Đơn đã chốt nhưng chưa phê duyệt
    const pendingApproval = orders
        .filter(o => o.isValidOrder && !o.ngayDuyet)
        .map(o => ({ ...o, age: o.ngayTao ? dayDiff(o.ngayTao, today) : null }))
        .sort((a, b) => (b.age || 0) - (a.age || 0));

    // Hủy đơn trong kỳ
    const cancelIn = (s, e) => orders.filter(o => o.isCancelled && inRange(o.ngayHuy, s, e))
        .map(o => ({ ...o, giaTriHuy: o.giaTriThucKy > 0 ? o.giaTriThucKy : o.giaTriHeThong }));
    const cancelled = cancelIn(P.start, P.elapsedEnd).sort((a, b) => b.giaTriHuy - a.giaTriHuy);
    const cancelValue = cancelled.reduce((s, o) => s + o.giaTriHuy, 0);
    const cancelPrev = cancelIn(...P.prev.range);
    const cancelPrevValue = cancelPrev.reduce((s, o) => s + o.giaTriHuy, 0);
    const cancelRate = ratio(cancelValue, cur.value + cancelValue);
    const cancelRatePrev = ratio(cancelPrevValue, prev.value + cancelPrevValue);
    const reasonMap = new Map();
    for (const o of cancelled) {
        const key = norm(o.lyDoHuy) || '(chưa ghi lý do)';
        const r = reasonMap.get(key) || { reason: o.lyDoHuy || '(Chưa ghi lý do)', count: 0, value: 0 };
        r.count++; r.value += o.giaTriHuy; reasonMap.set(key, r);
    }
    const cancelReasons = [...reasonMap.values()].sort((a, b) => b.value - a.value);

    // Công nợ (ảnh chụp tại hôm nay)
    const DEBT_BUCKETS = [['Chưa đến hạn', -Infinity, 0], ['Quá hạn 1–30 ngày', 1, 30], ['Quá hạn 31–60 ngày', 31, 60], ['Quá hạn 61–90 ngày', 61, 90], ['Quá hạn trên 90 ngày', 91, Infinity]];
    const debts = orders
        .filter(o => !o.isCancelled && o.congNo > 0 && !o.ngayXongCongNo)
        .map(o => ({ ...o, overdue: o.hanCongNo ? dayDiff(o.hanCongNo, today) : null }))
        .sort((a, b) => (b.overdue ?? -1e9) - (a.overdue ?? -1e9) || b.congNo - a.congNo);
    const hasDebtData = allOrders.some(o => o.congNo > 0 || o.hanCongNo);
    const debtTotal = debts.reduce((s, o) => s + o.congNo, 0);
    const debtOverdue = debts.filter(o => o.overdue !== null && o.overdue > 0);
    const debtOverdueValue = debtOverdue.reduce((s, o) => s + o.congNo, 0);
    const debtBuckets = DEBT_BUCKETS.map(([label, lo, hi]) => {
        const list = debts.filter(o => o.overdue !== null && o.overdue >= lo && o.overdue <= hi);
        return { label, count: list.length, value: list.reduce((s, o) => s + o.congNo, 0) };
    });
    const noDue = debts.filter(o => o.overdue === null);
    if (noDue.length) debtBuckets.push({ label: 'Chưa nhập thời hạn', count: noDue.length, value: noDue.reduce((s, o) => s + o.congNo, 0) });

    // Theo nhân viên
    const nvKeys = new Set();
    for (const o of orders) {
        if (inRange(o.ngayDuyet, P.start, P.elapsedEnd) || inRange(o.ngayTao, P.start, P.elapsedEnd)) nvKeys.add(o.nvKey);
    }
    for (const q of activeQuotes) nvKeys.add(q.nvKey);
    for (const d of debtOverdue) nvKeys.add(d.nvKey);
    if (nvFilter) { nvKeys.clear(); nvKeys.add(nvFilter.key); }

    const employees = [...nvKeys].map(key => {
        const nv = nvMap.get(key) || { key, ten: orders.find(o => o.nvKey === key)?.nvTen || key };
        const mine = (list) => list.filter(o => o.nvKey === key);
        const c = sumRev(P.start, P.elapsedEnd, mine(revenueOrders));
        const y = sumRev(...P.yoy.range, mine(revenueOrders));
        const t = kpiApplicable ? kpiTarget(kpis, nv, P.start, P.end) : 0;
        const cv = conversion(P.start, P.elapsedEnd, mine(orders));
        const myQuotes = mine(activeQuotes);
        const myCancel = mine(cancelled);
        let moi = 0;
        for (const kh of khMoi) if (revenueOrders.some(o => o.khId === kh && o.nvKey === key && inRange(o.ngayDuyet, P.start, P.elapsedEnd))) moi++;
        return {
            key, ten: nv.ten,
            doanhSo: c.value, soDon: c.count, giaTriTB: c.avg,
            cungKy: y.value, deltaYoY: pctChange(c.value, y.value),
            kpi: t, kpiPct: ratio(c.value, t),
            forecastPct: t > 0 && P.inProgress && P.elapsedDays > 0 ? (c.value / P.elapsedDays * P.totalDays) / t : null,
            baoGiaTao: cv.created, tyLeChot: cv.rate, chuKyChot: cv.cycleAvg,
            pipelineValue: myQuotes.reduce((s, q) => s + q.giaTriHeThong, 0), pipelineCount: myQuotes.length,
            baoGiaTreo: mine(staleQuotes).length,
            khachMoi: moi,
            huyCount: myCancel.length, huyValue: myCancel.reduce((s, o) => s + o.giaTriHuy, 0),
            congNoQuaHan: mine(debtOverdue).reduce((s, o) => s + o.congNo, 0),
            share: ratio(c.value, cur.value),
        };
    }).sort((a, b) => b.doanhSo - a.doanhSo || b.pipelineValue - a.pipelineValue);

    // Khách hàng trong kỳ
    const khAgg = (s, e) => {
        const m = new Map();
        for (const o of revenueOrders) {
            if (!inRange(o.ngayDuyet, s, e)) continue;
            const k = o.khId || o.khTen;
            const a = m.get(k) || { khId: o.khId, ten: o.khTen, loai: o.loaiKh, tinh: o.tinh, nv: o.nvTen, value: 0, count: 0, last: null };
            a.value += o.revenue; a.count++;
            if (!a.last || o.ngayDuyet > a.last) { a.last = o.ngayDuyet; a.nv = o.nvTen; }
            m.set(k, a);
        }
        return m;
    };
    const khCur = khAgg(P.start, P.elapsedEnd);
    const khYoy = khAgg(...P.yoy.range);
    const customers = [...khCur.entries()].map(([k, a]) => ({
        ...a, share: ratio(a.value, cur.value), cungKy: khYoy.get(k)?.value || 0,
        isNew: khMoi.has(a.khId),
    })).sort((a, b) => b.value - a.value);
    const top5Share = ratio(customers.slice(0, 5).reduce((s, c) => s + c.value, 0), cur.value);
    const groupBy = (list, keyFn) => {
        const m = new Map();
        for (const c of list) {
            const k = keyFn(c);
            const g = m.get(k) || { name: k, value: 0, customers: 0 };
            g.value += c.value; g.customers++; m.set(k, g);
        }
        return [...m.values()].map(g => ({ ...g, share: ratio(g.value, cur.value) })).sort((a, b) => b.value - a.value);
    };
    const byCustomerType = groupBy(customers, c => c.loai);
    const byProvince = groupBy(customers, c => c.tinh);

    // Khách ngủ đông: có mua trong 12 tháng, không phát sinh > 90 ngày (tính tới cuối kỳ)
    const ref = P.elapsedEnd;
    const lastBuy = new Map();
    for (const o of revenueOrders) {
        if (!o.ngayDuyet || o.ngayDuyet > ref) continue;
        const k = o.khId || o.khTen;
        const a = lastBuy.get(k) || { khId: o.khId, ten: o.khTen, loai: o.loaiKh, tinh: o.tinh, last: null, nv: o.nvTen, value12m: 0, count12m: 0 };
        if (!a.last || o.ngayDuyet > a.last) { a.last = o.ngayDuyet; a.nv = o.nvTen; }
        if (o.ngayDuyet >= addDays(ref, -LOOKBACK_DAYS)) { a.value12m += o.revenue; a.count12m++; }
        lastBuy.set(k, a);
    }
    const dormant = [...lastBuy.values()]
        .map(a => ({ ...a, idle: dayDiff(a.last, ref) }))
        .filter(a => a.idle > DORMANT_DAYS && a.value12m > 0)
        .sort((a, b) => b.value12m - a.value12m);
    const dormantValue = dormant.reduce((s, a) => s + a.value12m, 0);

    // Cơ cấu dòng sản phẩm (giá trị dòng hàng theo báo giá của các đơn ghi nhận doanh số)
    const productMix = (s, e) => {
        const ids = new Set(revenueOrders.filter(o => inRange(o.ngayDuyet, s, e)).map(o => o.maDH));
        const m = new Map();
        const add = (g, v) => m.set(g, (m.get(g) || 0) + v);
        for (const r of data.pvc) if (ids.has(str(r[PVC.maDH]))) { const c = str(r[PVC.nhomSP]); add(PVC_GROUPS[c] || c || 'Khác', toNumber(r[PVC.thanhTien])); }
        for (const r of data.nk) if (ids.has(str(r[NK.maDH]))) { const c = str(r[NK.nhomSP]); add(NK_GROUPS[c] || c || 'Nhôm kính', toNumber(r[NK.thanhTien])); }
        return m;
    };
    const pmCur = productMix(P.start, P.elapsedEnd);
    const pmYoy = productMix(...P.yoy.range);
    const pmTotal = [...pmCur.values()].reduce((a, b) => a + b, 0);
    const products = [...new Set([...pmCur.keys(), ...pmYoy.keys()])]
        .map(name => ({ name, value: pmCur.get(name) || 0, cungKy: pmYoy.get(name) || 0 }))
        .map(p => ({ ...p, share: ratio(p.value, pmTotal), delta: pctChange(p.value, p.cungKy) }))
        .filter(p => p.value > 0 || p.cungKy > 0)
        .sort((a, b) => b.value - a.value || b.cungKy - a.cungKy);

    // Xu hướng 12 tháng của năm báo cáo và năm trước
    const months = [];
    let cumN = 0, cumY = 0, cumK = 0;
    for (let m = 1; m <= 12; m++) {
        const [s, e] = periodRange('thang', P.year, m);
        const [ys, ye] = periodRange('thang', P.year - 1, m);
        const n = s > today ? null : sumRev(s, minDate(e, today));
        const y = sumRev(ys, ye);
        const k = kpiApplicable ? kpiTarget(kpis, nvFilter, s, e) : 0;
        if (n) cumN += n.value;
        cumY += y.value; cumK += k;
        months.push({
            month: m, label: `T${m}`,
            value: n ? n.value : null, nhua: n ? n.nhua : null, nhom: n ? n.nhom : null, count: n ? n.count : null,
            lastYear: y.value, kpi: k, delta: n ? pctChange(n.value, y.value) : null,
            cum: n ? cumN : null, cumLastYear: cumY, cumKpi: cumK,
            partial: !!n && e > today,
        });
    }

    // Chi tiết đơn trong kỳ
    const detail = revenueOrders.filter(o => inRange(o.ngayDuyet, P.start, P.elapsedEnd)).sort((a, b) => b.ngayDuyet - a.ngayDuyet);
    const page = Math.max(1, parseInt(query.trang, 10) || 1);
    const totalPages = Math.max(1, Math.ceil(detail.length / PAGE_SIZE));

    // Chất lượng dữ liệu
    const missingValue = orders.filter(o => o.isValidOrder && inRange(o.ngayDuyet, P.start, P.elapsedEnd) && !(o.giaTriThucKy > 0));
    const missingCustomer = detail.filter(o => !o.khId);
    const nvNoKpi = kpis.length && mang === 'all' ? employees.filter(e => e.doanhSo > 0 && !(e.kpi > 0)) : [];

    const model = {
        today, period: P, loadedAt: data.loadedAt,
        filters: { ky: P.ky, nam: P.year, thang: P.ky === 'thang' ? P.idx : (today.getMonth() + 1), quy: P.ky === 'quy' ? P.idx : (Math.floor(today.getMonth() / 3) + 1), nv: nvFilter ? nvFilter.key : 'all', mang },
        nvFilter, mangLabel: { all: 'Tất cả mảng', nhua: 'Mảng nhựa PVC', nhom: 'Mảng nhôm kính' }[mang],
        nhanVienList, kpiApplicable, hasKpiData: kpis.length > 0,
        overview: {
            revenue: cur, prev, yoy,
            deltaPrev: pctChange(cur.value, prev.value), deltaYoY: pctChange(cur.value, yoy.value),
            avgDeltaYoY: pctChange(cur.avg, yoy.avg),
            target, kpiPct: ratio(cur.value, target), forecast, forecastPct: ratio(forecast, target), neededPerDay, remainingDays,
            conv, convPrev,
            khMoi: khMoi.size, khMoiPrev: khMoiPrev.size,
            pipelineValue, pipelineCount: activeQuotes.length,
            staleCount: staleQuotes.length, staleValue: staleQuotes.reduce((s, q) => s + q.giaTriHeThong, 0),
            pendingCount: pendingApproval.length, pendingValue: pendingApproval.reduce((s, o) => s + (o.giaTriThucKy || o.giaTriHeThong), 0),
            cancelCount: cancelled.length, cancelValue, cancelRate, cancelRatePrev,
            debtTotal, debtOverdueValue, debtOverdueCount: debtOverdue.length,
            mangShare: { nhua: ratio(cur.nhua, cur.value), nhom: ratio(cur.nhom, cur.value) },
            mangYoY: { nhua: pctChange(cur.nhua, yoy.nhua), nhom: pctChange(cur.nhom, yoy.nhom) },
        },
        months, employees,
        customers, top5Share, byCustomerType, byProvince, dormant, dormantValue,
        quoteBuckets, openQuotes, activeQuotes, staleQuotes, pendingApproval,
        products, productTotal: pmTotal,
        cancelled, cancelReasons,
        hasDebtData, debts, debtBuckets, debtOverdue,
        detail, detailPage: detail.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE), page, totalPages, pageSize: PAGE_SIZE,
        dataQuality: { missingValue, missingCustomer, nvNoKpi },
    };
    model.insights = buildInsights(model);
    return model;
}

// ---------------------------------------------------------------------------
// Nhận định & đề xuất (dựa trên quy tắc)
// level: good | info | warning | serious | critical
// ---------------------------------------------------------------------------
function buildInsights(m) {
    const P = m.period, O = m.overview, out = [];
    const push = (level, audience, title, detail, action) => out.push({ level, audience, title, detail, action });

    if (P.isFuture) {
        push('info', ['TGĐ', 'TPKD'], `${P.label} chưa bắt đầu`, 'Chưa có số liệu phát sinh.', 'Chọn kỳ khác để xem báo cáo.');
        return out;
    }

    // 1. Kế hoạch doanh số
    if (m.kpiApplicable && O.target > 0) {
        const pct = O.kpiPct;
        if (P.inProgress) {
            const lv = O.forecastPct >= 1 ? 'good' : O.forecastPct >= 0.85 ? 'warning' : 'serious';
            push(lv, ['TGĐ', 'TPKD'],
                `Dự báo đạt ${fmtPct(O.forecastPct)} kế hoạch ${P.label.toLowerCase()}`,
                `Đã đạt ${fmtMoneyShort(O.revenue.value)} = ${fmtPct(pct)} kế hoạch ${fmtMoneyShort(O.target)} sau ${fmtPct(P.timeShare)} thời gian. Giữ tốc độ hiện tại, cuối kỳ ước đạt ${fmtMoneyShort(O.forecast)}.`,
                O.forecastPct < 1 && O.neededPerDay > 0
                    ? `Cần bình quân ${fmtMoneyShort(O.neededPerDay)}/ngày trong ${O.remainingDays} ngày còn lại. Ưu tiên chốt ${O.pipelineCount} báo giá đang mở (${fmtMoneyShort(O.pipelineValue)}) và ${O.pendingCount} đơn chờ duyệt.`
                    : 'Duy trì nhịp chốt đơn; cân nhắc nâng mục tiêu kỳ sau.');
        } else {
            const lv = pct >= 1 ? 'good' : pct >= 0.85 ? 'warning' : 'serious';
            push(lv, ['TGĐ', 'TPKD'],
                `${P.label} đạt ${fmtPct(pct)} kế hoạch doanh số`,
                `Thực đạt ${fmtMoneyShort(O.revenue.value)} / kế hoạch ${fmtMoneyShort(O.target)} (${pct >= 1 ? 'vượt' : 'thiếu'} ${fmtMoneyShort(Math.abs(O.revenue.value - O.target))}).`,
                pct >= 1 ? 'Ghi nhận kết quả; xem lại mức kế hoạch kỳ tới.' : 'Phân tích nguyên nhân hụt theo nhân viên và mảng bên dưới; điều chỉnh kế hoạch hành động kỳ tới.');
        }
    } else if (!m.hasKpiData) {
        push('info', ['TGĐ', 'TPKD'], 'Chưa có kế hoạch doanh số để so sánh',
            'Bảng KPI_CHI_TIEU chưa có chỉ tiêu "Doanh số bán hàng" đang áp dụng.',
            'Nhập chỉ tiêu doanh số theo tháng cho từng nhân viên (theo mã NV) để báo cáo đo được % hoàn thành và dự báo.');
    }

    // 2. Tăng trưởng cùng kỳ
    if (O.deltaYoY !== null) {
        const d = O.deltaYoY;
        const drivers = ['nhua', 'nhom'].map(k => ({ k, diff: (O.revenue[k] || 0) - (O.yoy[k] || 0) })).sort((a, b) => Math.abs(b.diff) - Math.abs(a.diff));
        const drv = drivers[0];
        const name = drv.k === 'nhom' ? 'mảng nhôm kính' : 'mảng nhựa PVC';
        push(d >= 0.05 ? 'good' : d > -0.05 ? 'info' : d > -0.2 ? 'warning' : 'serious', ['TGĐ'],
            `Doanh số ${d >= 0 ? 'tăng' : 'giảm'} ${fmtDelta(d).replace(/^[+−]/, '')} so với cùng kỳ ${P.yoy.label.toLowerCase()}`,
            `${fmtMoneyShort(O.revenue.value)} so với ${fmtMoneyShort(O.yoy.value)}${P.inProgress ? ` (cùng ${P.elapsedDays} ngày đầu kỳ)` : ''}. Biến động lớn nhất đến từ ${name} (${drv.diff >= 0 ? '+' : '−'}${fmtMoneyShort(Math.abs(drv.diff))}). Số đơn ${O.revenue.count} so với ${O.yoy.count}; giá trị TB/đơn ${fmtDelta(O.avgDeltaYoY)}.`,
            d < -0.05 ? `Rà soát ${name}: số lượng đơn giảm hay giá trị đơn giảm, để chọn giải pháp (tăng khách mới hay bán thêm cho khách hiện có).` : null);
    }

    // 3. Nhân viên dưới kế hoạch
    if (m.kpiApplicable && !m.nvFilter) {
        const low = m.employees.filter(e => e.kpi > 0 && (P.inProgress ? (e.forecastPct ?? 0) : (e.kpiPct ?? 0)) < 0.7);
        if (low.length) {
            push('serious', ['TPKD'], `${low.length} nhân viên ${P.inProgress ? 'dự báo' : ''} dưới 70% kế hoạch`,
                low.slice(0, 6).map(e => `${e.ten} ${fmtPct(P.inProgress ? e.forecastPct : e.kpiPct)}`).join(' · ') + (low.length > 6 ? ' …' : ''),
                'Họp 1:1 với từng nhân viên: rà danh sách báo giá đang mở và khách ngủ đông của họ, đặt mục tiêu tuần.');
        }
        const zero = m.employees.filter(e => e.doanhSo === 0 && e.kpi > 0);
        if (zero.length) push('warning', ['TPKD'], `${zero.length} nhân viên có kế hoạch nhưng chưa có doanh số trong kỳ`, zero.map(e => e.ten).join(', '), 'Kiểm tra tình trạng công việc và hỗ trợ chốt đơn.');
    }

    // 4. Báo giá treo / đơn chờ duyệt
    if (O.staleCount) {
        push('warning', ['TPKD', 'NVKD'], `${O.staleCount} báo giá treo quá ${PIPELINE_ACTIVE_DAYS} ngày (${fmtMoneyShort(O.staleValue)})`,
            'Báo giá cũ không được đóng làm phễu bán hàng ảo, che khuất cơ hội thật.',
            'Nhân viên gọi lại khách trong tuần này: chốt, hẹn lại hoặc đóng. Đề xuất thêm trạng thái "Mất báo giá" + lý do trên AppSheet để đo tỷ lệ thua và nguyên nhân.');
    }
    if (O.pendingCount) {
        const old = m.pendingApproval.filter(o => (o.age || 0) > 3);
        push(old.length ? 'warning' : 'info', ['TPKD', 'Kế toán'], `${O.pendingCount} đơn đã chốt đang chờ phê duyệt (${fmtMoneyShort(O.pendingValue)})`,
            old.length ? `${old.length} đơn chờ quá 3 ngày.` : 'Các đơn đều mới phát sinh.',
            'Đẩy nhanh phê duyệt để kịp ghi nhận doanh số và đưa vào sản xuất.');
    }

    // 5. Tỷ lệ chốt
    if (O.conv.created >= 5) {
        const d = O.convPrev.rate !== null && O.conv.rate !== null ? O.conv.rate - O.convPrev.rate : null;
        push(d !== null && d < -0.05 ? 'warning' : 'info', ['TPKD'],
            `Tỷ lệ chốt ${fmtPct(O.conv.rate)} (${O.conv.won}/${O.conv.created} báo giá tạo trong kỳ)`,
            `Kỳ trước: ${fmtPct(O.convPrev.rate)}.${O.conv.cycleAvg !== null ? ` Thời gian chốt TB ${Math.round(O.conv.cycleAvg)} ngày.` : ''} Báo giá tạo cuối kỳ có thể chưa kịp chốt.`,
            d !== null && d < -0.05 ? 'So sánh tỷ lệ chốt giữa các nhân viên để tìm cách làm hiệu quả và nhân rộng.' : null);
    }

    // 6. Tập trung khách hàng
    if (m.customers.length >= 5 && m.top5Share !== null && m.top5Share > 0.5) {
        push('warning', ['TGĐ'], `5 khách lớn nhất chiếm ${fmtPct(m.top5Share)} doanh số`,
            m.customers.slice(0, 5).map(c => `${c.ten} ${fmtPct(c.share)}`).join(' · '),
            'Rủi ro phụ thuộc: giữ quan hệ cấp quản lý với nhóm khách này, đồng thời đặt chỉ tiêu khách mới cho phòng kinh doanh.');
    }

    // 7. Khách mới
    if (!P.isFuture) {
        push(O.khMoi >= O.khMoiPrev ? 'info' : 'warning', ['TGĐ', 'TPKD'], `${O.khMoi} khách hàng mới phát sinh đơn`,
            `Kỳ trước: ${O.khMoiPrev}.`, O.khMoi < O.khMoiPrev ? 'Tăng hoạt động tìm kiếm khách mới (quảng cáo, đại lý, khảo sát công trình).' : null);
    }

    // 8. Khách ngủ đông
    if (m.dormant.length) {
        push('warning', ['TPKD', 'NVKD'], `${m.dormant.length} khách ngủ đông – đã mua ${fmtMoneyShort(m.dormantValue)} trong 12 tháng`,
            `Không phát sinh đơn quá ${DORMANT_DAYS} ngày. Lớn nhất: ${m.dormant.slice(0, 3).map(c => `${c.ten} (${fmtMoneyShort(c.value12m)}, ${c.idle} ngày)`).join('; ')}.`,
            'Giao danh sách cho nhân viên phụ trách gọi chăm sóc lại; đây là nguồn doanh số nhanh nhất vì khách đã quen sản phẩm.');
    }

    // 9. Hủy đơn
    if (O.cancelCount) {
        const top = m.cancelReasons[0];
        push(O.cancelRate > 0.1 ? 'serious' : O.cancelRate > 0.05 ? 'warning' : 'info', ['TGĐ', 'TPKD'],
            `Hủy ${O.cancelCount} đơn – ${fmtMoneyShort(O.cancelValue)} (${fmtPct(O.cancelRate, 1)} giá trị)`,
            `Kỳ trước: ${fmtPct(O.cancelRatePrev, 1)}. Lý do lớn nhất: ${top.reason} (${top.count} đơn, ${fmtMoneyShort(top.value)}).`,
            m.cancelReasons.some(r => norm(r.reason) === '(chưa ghi lý do)') ? 'Bắt buộc ghi lý do hủy để phân tích nguyên nhân (sản xuất, giao vận, giá…).' : 'Làm việc với bộ phận liên quan đến lý do hủy chính.');
    }

    // 10. Công nợ
    if (m.hasDebtData && O.debtOverdueValue > 0) {
        const over60 = m.debtOverdue.filter(d => d.overdue > 60);
        push(over60.length ? 'critical' : 'serious', ['Kế toán', 'TGĐ', 'NVKD'],
            `Công nợ quá hạn ${fmtMoneyShort(O.debtOverdueValue)} / ${O.debtOverdueCount} đơn`,
            `Tổng công nợ đang theo dõi ${fmtMoneyShort(O.debtTotal)}.${over60.length ? ` ${over60.length} đơn quá hạn trên 60 ngày (${fmtMoneyShort(over60.reduce((s, d) => s + d.congNo, 0))}).` : ''}`,
            'Kế toán gửi danh sách cho nhân viên phụ trách thu hồi; cân nhắc tạm dừng giao hàng mới cho khách quá hạn trên 60 ngày.');
    } else if (!m.hasDebtData) {
        push('info', ['Kế toán'], 'Chưa có dữ liệu công nợ', 'Cột Cong_no / Thoi_han_hoan_thanh_cong_no trên Don_hang đang trống.',
            'Kế toán cập nhật số công nợ và thời hạn thanh toán của từng đơn để theo dõi tuổi nợ.');
    }

    // 11. Chất lượng dữ liệu
    const dq = m.dataQuality;
    if (dq.missingValue.length) {
        push('warning', ['Kế toán', 'NVKD'], `${dq.missingValue.length} đơn đã duyệt chưa nhập giá trị thực ký`,
            `Giá trị trên hệ thống ${fmtMoneyShort(dq.missingValue.reduce((s, o) => s + o.giaTriHeThong, 0))} chưa được tính vào doanh số.`,
            'Nhân viên tạo đơn nhập "Giá trị đơn hàng thực ký" để doanh số đầy đủ.');
    }
    if (dq.nvNoKpi.length) {
        push('info', ['TPKD'], `${dq.nvNoKpi.length} nhân viên có doanh số nhưng chưa có kế hoạch`, dq.nvNoKpi.map(e => e.ten).join(', '), 'Bổ sung chỉ tiêu cho các nhân viên này trong KPI_CHI_TIEU.');
    }

    const order = { critical: 0, serious: 1, warning: 2, info: 3, good: 4 };
    return out.sort((a, b) => order[a.level] - order[b.level]);
}

// ---------------------------------------------------------------------------
// Excel
// ---------------------------------------------------------------------------
const XL_FMT = { money: '#,##0', int: '#,##0', pct: '0.0%', date: 'dd/mm/yyyy', num1: '#,##0.0' };
const toExcelDate = (d) => (d ? new Date(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate())) : null);

function safeSheetName(name) {
    return name.replace(/[\\/?*[\]:]/g, '-').slice(0, 31);
}

// columns: [{ header, value: row => any, fmt?: 'money'|'int'|'pct'|'date'|'num1', total?: 'sum' }]
function addTableSheet(wb, name, title, subtitle, columns, rows, { orientation = 'portrait', note } = {}) {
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

async function buildExcel(m) {
    const wb = new exceljs.Workbook();
    wb.creator = 'Hệ thống báo cáo kinh doanh';
    wb.created = new Date();
    const P = m.period, O = m.overview;
    const scope = `${P.label}${P.inProgress ? ` (tính đến ${fmtDate(P.elapsedEnd)})` : ''} · ${m.nvFilter ? m.nvFilter.ten : 'Toàn phòng kinh doanh'} · ${m.mangLabel}`;
    const lfl = P.inProgress ? ' (cùng số ngày)' : '';

    // 1. Tổng quan
    const kpiRows = [
        { name: 'Doanh số thực ký', cur: O.revenue.value, prev: O.prev.value, yoy: O.yoy.value, fmt: 'money' },
        { name: 'Số đơn hàng', cur: O.revenue.count, prev: O.prev.count, yoy: O.yoy.count, fmt: 'int' },
        { name: 'Giá trị trung bình/đơn', cur: O.revenue.avg, prev: O.prev.avg, yoy: O.yoy.avg, fmt: 'money' },
        { name: 'Doanh số mảng nhựa PVC', cur: O.revenue.nhua, prev: O.prev.nhua, yoy: O.yoy.nhua, fmt: 'money' },
        { name: 'Doanh số mảng nhôm kính', cur: O.revenue.nhom, prev: O.prev.nhom, yoy: O.yoy.nhom, fmt: 'money' },
        { name: 'Khách hàng mới', cur: O.khMoi, prev: O.khMoiPrev, yoy: null, fmt: 'int' },
        { name: 'Tỷ lệ chốt báo giá', cur: O.conv.rate, prev: O.convPrev.rate, yoy: null, fmt: 'pct', noDelta: true },
        { name: 'Giá trị hủy đơn', cur: O.cancelValue, prev: null, yoy: null, fmt: 'money' },
        { name: 'Tỷ lệ hủy (theo giá trị)', cur: O.cancelRate, prev: O.cancelRatePrev, yoy: null, fmt: 'pct', noDelta: true },
    ];
    if (m.kpiApplicable && O.target > 0) {
        kpiRows.splice(1, 0, { name: 'Kế hoạch doanh số kỳ', cur: O.target, fmt: 'money' },
            { name: '% hoàn thành kế hoạch', cur: O.kpiPct, fmt: 'pct' });
        if (P.inProgress) kpiRows.splice(3, 0, { name: 'Dự báo cuối kỳ (theo tốc độ hiện tại)', cur: O.forecast, fmt: 'money' });
    }
    const ws0 = addTableSheet(wb, 'Tổng quan', 'BÁO CÁO KINH DOANH – TỔNG QUAN', scope, [
        { header: 'Chỉ tiêu', value: r => r.name },
        { header: 'Kỳ này', value: r => r.cur, fmt: 'money' },
        { header: `Kỳ trước${lfl}`, value: r => r.prev, fmt: 'money' },
        { header: 'Thay đổi', value: r => (r.noDelta || r.prev === null || r.prev === undefined ? null : pctChange(r.cur, r.prev)), fmt: 'pct' },
        { header: `Cùng kỳ năm trước${lfl}`, value: r => r.yoy, fmt: 'money' },
        { header: 'Thay đổi', value: r => (r.noDelta || r.yoy === null || r.yoy === undefined ? null : pctChange(r.cur, r.yoy)), fmt: 'pct' },
    ], kpiRows, { orientation: 'landscape' });
    // định dạng đúng từng dòng (pct/int)
    kpiRows.forEach((k, i) => {
        const row = ws0.getRow(5 + i);
        [2, 3, 5].forEach(c => { row.getCell(c).numFmt = XL_FMT[k.fmt]; });
    });
    addTableSheet(wb, 'Nhận định & đề xuất', 'NHẬN ĐỊNH & ĐỀ XUẤT', scope, [
        { header: 'Mức độ', value: r => ({ critical: 'Nghiêm trọng', serious: 'Cần xử lý', warning: 'Lưu ý', info: 'Thông tin', good: 'Tốt' }[r.level]) },
        { header: 'Dành cho', value: r => r.audience.join(', ') },
        { header: 'Nhận định', value: r => r.title },
        { header: 'Chi tiết', value: r => r.detail },
        { header: 'Đề xuất hành động', value: r => r.action || '' },
    ], m.insights, { orientation: 'landscape' });

    // 2. Xu hướng tháng
    addTableSheet(wb, 'Xu hướng theo tháng', `DOANH SỐ THEO THÁNG NĂM ${P.year} SO VỚI ${P.year - 1}`, scope, [
        { header: 'Tháng', value: r => `Tháng ${r.month}${r.partial ? ' (đang chạy)' : ''}` },
        { header: `Doanh số ${P.year}`, value: r => r.value, fmt: 'money', total: 'sum' },
        { header: `Doanh số ${P.year - 1}`, value: r => r.lastYear, fmt: 'money', total: 'sum' },
        { header: 'Tăng trưởng', value: r => r.delta, fmt: 'pct' },
        { header: 'Mảng nhựa PVC', value: r => r.nhua, fmt: 'money', total: 'sum' },
        { header: 'Mảng nhôm kính', value: r => r.nhom, fmt: 'money', total: 'sum' },
        { header: 'Số đơn', value: r => r.count, fmt: 'int', total: 'sum' },
        ...(m.kpiApplicable ? [{ header: 'Kế hoạch', value: r => r.kpi, fmt: 'money', total: 'sum' },
            { header: 'Lũy kế thực hiện', value: r => r.cum, fmt: 'money' },
            { header: 'Lũy kế kế hoạch', value: r => r.cumKpi, fmt: 'money' },
            { header: '% lũy kế', value: r => (r.cum !== null ? ratio(r.cum, r.cumKpi) : null), fmt: 'pct' }] : []),
    ], m.months, { orientation: 'landscape' });

    // 3. Nhân viên
    addTableSheet(wb, 'Nhân viên', 'HIỆU QUẢ THEO NHÂN VIÊN KINH DOANH', scope, [
        { header: 'Nhân viên', value: r => r.ten },
        { header: 'Doanh số', value: r => r.doanhSo, fmt: 'money', total: 'sum' },
        { header: 'Tỷ trọng', value: r => r.share, fmt: 'pct' },
        ...(m.kpiApplicable ? [{ header: 'Kế hoạch kỳ', value: r => r.kpi, fmt: 'money', total: 'sum' },
            { header: '% kế hoạch', value: r => r.kpiPct, fmt: 'pct' },
            ...(P.inProgress ? [{ header: 'Dự báo % KH', value: r => r.forecastPct, fmt: 'pct' }] : [])] : []),
        { header: 'Cùng kỳ năm trước', value: r => r.cungKy, fmt: 'money', total: 'sum' },
        { header: 'Tăng trưởng', value: r => r.deltaYoY, fmt: 'pct' },
        { header: 'Số đơn', value: r => r.soDon, fmt: 'int', total: 'sum' },
        { header: 'Giá trị TB/đơn', value: r => r.giaTriTB, fmt: 'money' },
        { header: 'Báo giá tạo', value: r => r.baoGiaTao, fmt: 'int', total: 'sum' },
        { header: 'Tỷ lệ chốt', value: r => r.tyLeChot, fmt: 'pct' },
        { header: 'Ngày chốt TB', value: r => r.chuKyChot, fmt: 'num1' },
        { header: 'Báo giá đang mở', value: r => r.pipelineValue, fmt: 'money', total: 'sum' },
        { header: 'Báo giá treo', value: r => r.baoGiaTreo, fmt: 'int', total: 'sum' },
        { header: 'Khách mới', value: r => r.khachMoi, fmt: 'int', total: 'sum' },
        { header: 'Đơn hủy', value: r => r.huyCount, fmt: 'int', total: 'sum' },
        { header: 'Giá trị hủy', value: r => r.huyValue, fmt: 'money', total: 'sum' },
        { header: 'Công nợ quá hạn', value: r => r.congNoQuaHan, fmt: 'money', total: 'sum' },
    ], m.employees, { orientation: 'landscape' });

    // 4. Khách hàng
    addTableSheet(wb, 'Khách hàng', 'DOANH SỐ THEO KHÁCH HÀNG', scope, [
        { header: 'STT', value: r => r._i },
        { header: 'Khách hàng', value: r => r.ten },
        { header: 'Mã KH (SĐT)', value: r => r.khId },
        { header: 'Loại khách', value: r => r.loai },
        { header: 'Tỉnh', value: r => r.tinh },
        { header: 'Nhân viên', value: r => r.nv },
        { header: 'Doanh số', value: r => r.value, fmt: 'money', total: 'sum' },
        { header: 'Tỷ trọng', value: r => r.share, fmt: 'pct' },
        { header: 'Số đơn', value: r => r.count, fmt: 'int', total: 'sum' },
        { header: 'Cùng kỳ năm trước', value: r => r.cungKy, fmt: 'money', total: 'sum' },
        { header: 'Khách mới', value: r => (r.isNew ? 'Mới' : '') },
    ], m.customers.map((c, i) => ({ ...c, _i: i + 1 })), { orientation: 'landscape' });
    addTableSheet(wb, 'Theo loại khách & tỉnh', 'DOANH SỐ THEO LOẠI KHÁCH VÀ TỈNH', scope, [
        { header: 'Nhóm', value: r => r.group },
        { header: 'Tên', value: r => r.name },
        { header: 'Số khách', value: r => r.customers, fmt: 'int' },
        { header: 'Doanh số', value: r => r.value, fmt: 'money' },
        { header: 'Tỷ trọng', value: r => r.share, fmt: 'pct' },
    ], [...m.byCustomerType.map(g => ({ ...g, group: 'Loại khách' })), ...m.byProvince.map(g => ({ ...g, group: 'Tỉnh' }))]);
    addTableSheet(wb, 'Khách ngủ đông', `KHÁCH HÀNG NGỦ ĐÔNG (không phát sinh đơn quá ${DORMANT_DAYS} ngày, có mua trong 12 tháng)`, `Tính đến ${fmtDate(P.elapsedEnd)} · ${m.nvFilter ? m.nvFilter.ten : 'Toàn phòng'} · ${m.mangLabel}`, [
        { header: 'Khách hàng', value: r => r.ten },
        { header: 'Mã KH (SĐT)', value: r => r.khId },
        { header: 'Loại khách', value: r => r.loai },
        { header: 'Tỉnh', value: r => r.tinh },
        { header: 'NV phụ trách (đơn gần nhất)', value: r => r.nv },
        { header: 'Ngày mua gần nhất', value: r => r.last, fmt: 'date' },
        { header: 'Số ngày chưa mua', value: r => r.idle, fmt: 'int' },
        { header: 'Doanh số 12 tháng', value: r => r.value12m, fmt: 'money', total: 'sum' },
        { header: 'Số đơn 12 tháng', value: r => r.count12m, fmt: 'int', total: 'sum' },
    ], m.dormant, { orientation: 'landscape' });

    // 5. Báo giá & đơn chờ duyệt
    addTableSheet(wb, 'Báo giá đang mở', 'BÁO GIÁ ĐANG MỞ (chưa chốt, chưa hủy)', `Tại ngày ${fmtDate(m.today)} · ${m.nvFilter ? m.nvFilter.ten : 'Toàn phòng'} · ${m.mangLabel}`, [
        { header: 'Mã báo giá', value: r => r.maDH },
        { header: 'Ngày tạo', value: r => r.ngayTao, fmt: 'date' },
        { header: 'Số ngày', value: r => r.age, fmt: 'int' },
        { header: 'Tình trạng', value: r => (r.age > PIPELINE_ACTIVE_DAYS ? 'Treo' : 'Đang theo') },
        { header: 'Khách hàng', value: r => r.khTen },
        { header: 'Tỉnh', value: r => r.tinh },
        { header: 'Mảng', value: r => (r.mang === 'nhom' ? 'Nhôm kính' : 'Nhựa PVC') },
        { header: 'Nhân viên', value: r => r.nvTen },
        { header: 'Giá trị báo giá', value: r => r.giaTriHeThong, fmt: 'money', total: 'sum' },
    ], m.openQuotes, { orientation: 'landscape' });
    addTableSheet(wb, 'Đơn chờ phê duyệt', 'ĐƠN ĐÃ CHỐT CHỜ PHÊ DUYỆT', `Tại ngày ${fmtDate(m.today)}`, [
        { header: 'Mã đơn', value: r => r.maDH },
        { header: 'Ngày tạo', value: r => r.ngayTao, fmt: 'date' },
        { header: 'Số ngày chờ', value: r => r.age, fmt: 'int' },
        { header: 'Khách hàng', value: r => r.khTen },
        { header: 'Nhân viên', value: r => r.nvTen },
        { header: 'Giá trị', value: r => r.giaTriThucKy || r.giaTriHeThong, fmt: 'money', total: 'sum' },
    ], m.pendingApproval);

    // 6. Sản phẩm
    addTableSheet(wb, 'Dòng sản phẩm', 'CƠ CẤU DOANH SỐ THEO DÒNG SẢN PHẨM', scope, [
        { header: 'Dòng sản phẩm', value: r => r.name },
        { header: 'Giá trị kỳ này', value: r => r.value, fmt: 'money', total: 'sum' },
        { header: 'Tỷ trọng', value: r => r.share, fmt: 'pct' },
        { header: `Cùng kỳ ${P.year - 1}`, value: r => r.cungKy, fmt: 'money', total: 'sum' },
        { header: 'Tăng trưởng', value: r => r.delta, fmt: 'pct' },
    ], m.products, { note: 'Giá trị dòng hàng theo báo giá (Thanh_tien chi tiết) của các đơn đã ghi nhận doanh số – dùng để xem cơ cấu, có thể chênh với giá trị thực ký.' });

    // 7. Hủy đơn
    addTableSheet(wb, 'Hủy đơn', 'ĐƠN HÀNG HỦY TRONG KỲ', scope, [
        { header: 'Mã đơn', value: r => r.maDH },
        { header: 'Ngày ghi nhận', value: r => r.ngayHuy, fmt: 'date' },
        { header: 'Khách hàng', value: r => r.khTen },
        { header: 'Nhân viên', value: r => r.nvTen },
        { header: 'Mảng', value: r => (r.mang === 'nhom' ? 'Nhôm kính' : 'Nhựa PVC') },
        { header: 'Giá trị hủy', value: r => r.giaTriHuy, fmt: 'money', total: 'sum' },
        { header: 'Lý do hủy', value: r => r.lyDoHuy || '(chưa ghi)' },
    ], m.cancelled, { orientation: 'landscape' });

    // 8. Công nợ
    addTableSheet(wb, 'Công nợ', 'CÔNG NỢ PHẢI THU ĐANG THEO DÕI', `Tại ngày ${fmtDate(m.today)} · ${m.nvFilter ? m.nvFilter.ten : 'Toàn phòng'} · ${m.mangLabel}`, [
        { header: 'Mã đơn', value: r => r.maDH },
        { header: 'Khách hàng', value: r => r.khTen },
        { header: 'Nhân viên', value: r => r.nvTen },
        { header: 'Công nợ', value: r => r.congNo, fmt: 'money', total: 'sum' },
        { header: 'Thời hạn', value: r => r.hanCongNo, fmt: 'date' },
        { header: 'Số ngày quá hạn', value: r => (r.overdue !== null && r.overdue > 0 ? r.overdue : null), fmt: 'int' },
        { header: 'Giải trình', value: r => r.giaiTrinhCongNo },
    ], m.debts, { orientation: 'landscape' });

    // 9. Chi tiết đơn
    addTableSheet(wb, 'Chi tiết đơn hàng', 'CHI TIẾT ĐƠN HÀNG GHI NHẬN DOANH SỐ', scope, [
        { header: 'STT', value: r => r._i },
        { header: 'Ngày duyệt', value: r => r.ngayDuyet, fmt: 'date' },
        { header: 'Mã đơn', value: r => r.maDH },
        { header: 'Khách hàng', value: r => r.khTen },
        { header: 'Loại khách', value: r => r.loaiKh },
        { header: 'Tỉnh', value: r => r.tinh },
        { header: 'Nhóm SP', value: r => r.maNhomSP },
        { header: 'Loại đơn', value: r => r.loaiDon },
        { header: 'Nhân viên', value: r => r.nvTen },
        { header: 'Giá trị thực ký', value: r => r.giaTriThucKy, fmt: 'money', total: 'sum' },
    ], m.detail.map((o, i) => ({ ...o, _i: i + 1 })), { orientation: 'landscape' });

    // 10. Thiếu dữ liệu
    addTableSheet(wb, 'Thiếu dữ liệu', 'ĐƠN ĐÃ DUYỆT CHƯA CÓ GIÁ TRỊ THỰC KÝ (chưa tính vào doanh số)', scope, [
        { header: 'Mã đơn', value: r => r.maDH },
        { header: 'Ngày duyệt', value: r => r.ngayDuyet, fmt: 'date' },
        { header: 'Khách hàng', value: r => r.khTen },
        { header: 'Nhân viên', value: r => r.nvTen },
        { header: 'Giá trị trên hệ thống', value: r => r.giaTriHeThong, fmt: 'money', total: 'sum' },
    ], m.dataQuality.missingValue);

    return wb;
}

// ---------------------------------------------------------------------------
// Routes
// ---------------------------------------------------------------------------
function buildQuery(filters, extra = {}) {
    const q = { ...filters, ...extra };
    return Object.entries(q).filter(([, v]) => v !== undefined && v !== null && v !== '').map(([k, v]) => `${encodeURIComponent(k)}=${encodeURIComponent(v)}`).join('&');
}

// Dữ liệu cho biểu đồ (gửi xuống trình duyệt)
function chartPayload(m) {
    return {
        year: m.period.year,
        months: m.months.map(x => ({ label: x.label, value: x.value, lastYear: x.lastYear, kpi: x.kpi, cum: x.cum, cumLastYear: x.cumLastYear, cumKpi: x.cumKpi, nhua: x.nhua, nhom: x.nhom, partial: x.partial })),
        kpi: m.kpiApplicable,
        products: m.products.filter(p => p.value > 0).slice(0, 12).map(p => ({ name: p.name, value: p.value, share: p.share })),
    };
}

function viewLocals(m) {
    return {
        m,
        fmt: { money: fmtMoney, short: fmtMoneyShort, pct: fmtPct, delta: fmtDelta, date: fmtDate },
        qs: (extra) => buildQuery(m.filters, extra),
        chartJson: JSON.stringify(chartPayload(m)).replace(/</g, '\\u003c'),
    };
}

export function registerBaoCaoKinhDoanh(app, { sheets, spreadsheetId }) {
    app.get('/baocaokinhdoanh', async (req, res) => {
        try {
            const data = await loadData(sheets, spreadsheetId, { refresh: req.query.refresh === '1' });
            const m = buildReport(data, req.query);
            res.render('baocaokinhdoanh', viewLocals(m));
        } catch (error) {
            console.error('❌ Lỗi khi lập báo cáo kinh doanh:', error);
            res.status(500).send('Lỗi server khi lập báo cáo kinh doanh: ' + (error.message || error));
        }
    });

    app.get('/export/baocaokinhdoanh', async (req, res) => {
        try {
            const data = await loadData(sheets, spreadsheetId);
            const m = buildReport(data, req.query);
            const wb = await buildExcel(m);
            const who = m.nvFilter ? `_${m.nvFilter.ten}` : '';
            const fileName = `Bao_cao_kinh_doanh_${m.period.label.replace(/[ /]/g, '_')}${who}.xlsx`;
            res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
            res.setHeader('Content-Disposition', `attachment; filename="bao_cao_kinh_doanh.xlsx"; filename*=UTF-8''${encodeURIComponent(fileName)}`);
            await wb.xlsx.write(res);
            res.end();
        } catch (error) {
            console.error('❌ Lỗi khi xuất Excel báo cáo kinh doanh:', error);
            res.status(500).send('Lỗi khi xuất file Excel: ' + (error.message || error));
        }
    });
}

// Xuất thêm để kiểm thử
export { buildReport, buildExcel, viewLocals, parseOrders, toNumber, toDate, resolvePeriod };
