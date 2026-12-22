// helpers/excelPrint.js
// Dùng chung cho các file Excel xuất ra: tự cân chỉnh cột/hàng + thiết lập bản in A4.

// Tự cân chỉnh cột/hàng (không khuất chữ) + thiết lập bản in A4 cho 1 worksheet ExcelJS.
// Các dòng phía trên headerRow (tiêu đề, thông tin) không dùng để tính độ rộng cột:
// nên gộp ô cho chúng để chữ có đủ chỗ.
// opts: { headerRow, orientation: 'portrait'|'landscape', maxWidth, minWidth }
export function fitSheetForPrint(ws, opts = {}) {
    const {
        headerRow = 1,
        orientation = 'portrait',
        maxWidth = 40,
        minWidth = 6,
    } = opts;

    const colCount = ws.columnCount;
    const lastRow = ws.rowCount;

    // Chuỗi hiển thị của ô (ước lượng theo numFmt phổ biến)
    const displayText = (cell) => {
        let v = cell.value;
        if (v === null || v === undefined) return '';
        if (typeof v === 'object') {
            if (v.richText) v = v.richText.map(t => t.text).join('');
            else if (v.text !== undefined) v = v.text;
            else if (v.result !== undefined) v = v.result;
            else if (v instanceof Date) v = v.toLocaleDateString('vi-VN');
            else v = String(v);
        }
        if (typeof v === 'number') {
            return cell.numFmt && cell.numFmt.includes('#,##0')
                ? Math.round(v).toLocaleString('en-US')
                : String(v);
        }
        return String(v).normalize('NFC');
    };
    const isBold = (cell) => !!(cell.font && cell.font.bold);
    const textLen = (cell, s) => Math.ceil(s.length * (isBold(cell) ? 1.1 : 1));

    // Ô thuộc vùng merge (trừ ô gốc) và kích thước vùng merge của ô gốc
    const mergeSpan = new Map(); // 'r:c' -> số cột của vùng merge (ô gốc)
    const mergedChild = new Set();
    Object.values(ws._merges || {}).forEach(m => {
        const { top, left, bottom, right } = m.model || m;
        // Vùng gộp chỉ 1 cột (vd 'E5:E5') vẫn tính như ô thường khi đo độ rộng cột
        if (right > left) mergeSpan.set(`${top}:${left}`, right - left + 1);
        for (let r = top; r <= bottom; r++) {
            for (let c = left; c <= right; c++) {
                if (r !== top || c !== left) mergedChild.add(`${r}:${c}`);
            }
        }
    });

    // 1) Độ rộng cột: tính từ dòng header trở xuống, bỏ qua ô merge.
    //    widths = độ rộng mong muốn; floors = độ rộng tối thiểu không được co nhỏ hơn
    //    (số không xuống dòng được -> phải hiện đủ, chữ -> ít nhất bằng từ dài nhất).
    const widths = new Array(colCount).fill(minWidth);
    const floors = new Array(colCount).fill(minWidth);
    const longestWordLen = (s) => Math.max(0, ...s.split(/\s+/).map(w => w.length));
    for (let r = headerRow; r <= lastRow; r++) {
        const row = ws.getRow(r);
        for (let c = 1; c <= colCount; c++) {
            const key = `${r}:${c}`;
            if (mergedChild.has(key) || mergeSpan.has(key)) continue;
            const cell = row.getCell(c);
            const s = displayText(cell);
            if (!s) continue;
            const boldK = isBold(cell) ? 1.1 : 1;
            let need;
            let floor;
            if (typeof cell.value === 'number') {
                need = floor = s.length * boldK + 2;
            } else if (r === headerRow) {
                // Header được wrap: chỉ cần đủ cho từ dài nhất, và tối đa ~ 2 dòng
                const lw = longestWordLen(s);
                need = Math.max(lw, Math.ceil(s.length / 2)) * 1.1 + 2;
                floor = lw * 1.1 + 2;
            } else {
                need = Math.max(...s.split('\n').map(p => textLen(cell, p))) + 2;
                floor = Math.min(longestWordLen(s), 15) * boldK + 2;
            }
            widths[c - 1] = Math.max(widths[c - 1], Math.min(maxWidth, Math.ceil(need)));
            floors[c - 1] = Math.max(floors[c - 1], Math.min(maxWidth, Math.ceil(floor)));
        }
    }
    // Ô gộp nhiều cột từ dòng header trở xuống (chữ ký, dòng tổng...): tổng độ rộng các cột
    // trong vùng gộp phải đủ cho dòng chữ dài nhất -> bù phần thiếu vào cột rộng nhất của vùng.
    mergeSpan.forEach((span, key) => {
        const [r, c] = key.split(':').map(Number);
        if (r < headerRow) return;
        const cell = ws.getRow(r).getCell(c);
        const s = displayText(cell);
        if (!s) return;
        const need = Math.min(maxWidth * 2, Math.max(...s.split('\n').map(p => textLen(cell, p))) + 2);
        const idx = Array.from({ length: span }, (_, k) => c - 1 + k).filter(i => i < colCount);
        // So với mức tối thiểu (floors) vì khi co theo khổ giấy, cột có thể bị co về floor
        const have = idx.reduce((sum, i) => sum + floors[i], 0);
        if (have >= need) return;
        const widest = idx.reduce((best, i) => (widths[i] > widths[best] ? i : best), idx[0]);
        floors[widest] += need - have;
    });
    for (let i = 0; i < colCount; i++) widths[i] = Math.max(widths[i], floors[i]);

    // Giới hạn tổng chiều rộng theo khổ A4 (đơn vị ký tự ~ Calibri 11), lề 0.5".
    // Chỉ co phần "dư" trên mức tối thiểu; nếu vẫn vượt thì fitToWidth của Excel sẽ thu nhỏ bản in.
    const pageLimit = orientation === 'landscape' ? 150 : 102;
    const total = widths.reduce((s, w) => s + w, 0);
    if (total > pageLimit) {
        const floorTotal = floors.reduce((s, w) => s + w, 0);
        const slack = total - floorTotal;
        const ratio = slack > 0 ? Math.max(0, (pageLimit - floorTotal) / slack) : 0;
        for (let i = 0; i < colCount; i++) {
            widths[i] = Math.floor(floors[i] + (widths[i] - floors[i]) * ratio);
        }
    } else if (total < pageLimit * 0.9) {
        // Bảng hẹp: giãn các cột (trừ cột đầu - STT) để bảng gần kín bề ngang trang, tối đa x1.8
        const growable = widths.slice(1).reduce((s, w) => s + w, 0);
        if (growable > 0) {
            const k = Math.min(1.8, 1 + (pageLimit * 0.95 - total) / growable);
            for (let i = 1; i < colCount; i++) widths[i] = Math.floor(widths[i] * k);
        }
    }
    // ExcelJS coi width = 9 là "mặc định" và không ghi ra file (Excel sẽ dùng 8.43) -> tránh đúng giá trị 9
    widths.forEach((w, i) => { ws.getColumn(i + 1).width = w === 9 ? 9.5 : w; });

    // 2) Bật wrapText cho toàn bộ ô có dữ liệu và ước lượng chiều cao hàng
    for (let r = 1; r <= lastRow; r++) {
        const row = ws.getRow(r);
        let maxLines = 1;
        let maxFont = 11;
        for (let c = 1; c <= colCount; c++) {
            const key = `${r}:${c}`;
            if (mergedChild.has(key)) continue;
            const cell = row.getCell(c);
            const s = displayText(cell);
            if (!s) continue;
            const span = mergeSpan.get(key) || 1;
            let avail = 0;
            for (let k = 0; k < span; k++) avail += widths[c - 1 + k] || minWidth;
            const fontSize = (cell.font && cell.font.size) || 11;
            const scaleFont = fontSize / 11;
            const lines = s.split('\n').reduce((sum, part) => {
                const len = textLen(cell, part) * scaleFont;
                return sum + Math.max(1, Math.ceil(len / Math.max(1, avail - 1)));
            }, 0);
            maxLines = Math.max(maxLines, lines);
            maxFont = Math.max(maxFont, fontSize);
            cell.alignment = Object.assign({ vertical: 'middle' }, cell.alignment || {}, { wrapText: true });
        }
        row.height = Math.max(18, Math.ceil(maxLines * maxFont * 1.35 + 4));
    }

    // 3) Thiết lập in: A4, vừa 1 trang ngang, lặp lại dòng header mỗi trang
    const lastColLetter = ws.getColumn(colCount).letter;
    ws.pageSetup = {
        paperSize: 9, // A4
        orientation,
        fitToPage: true,
        fitToWidth: 1,
        fitToHeight: 0,
        horizontalCentered: true,
        margins: { left: 0.5, right: 0.5, top: 0.6, bottom: 0.6, header: 0.3, footer: 0.3 },
        printArea: `A1:${lastColLetter}${lastRow}`,
        printTitlesRow: `${headerRow}:${headerRow}`,
    };
    ws.headerFooter = { oddFooter: '&CTrang &P / &N' };
}
