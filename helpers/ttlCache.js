// Bộ nhớ đệm có hạn dùng cho dữ liệu ít thay đổi (ví dụ ảnh logo/watermark trên Drive).
// - Trong hạn dùng: trả lại bản đã lưu, không gọi lại nguồn.
// - Nhiều yêu cầu cùng lúc khi chưa có / hết hạn: dùng chung 1 lần tải.
// - Tải lỗi hoặc trả về rỗng: không lưu kết quả rỗng; nếu còn bản cũ thì dùng tạm bản cũ
//   và thử tải lại sau retryMs.
export function createTtlCache(load, { ttlMs, retryMs = 5 * 60 * 1000 }) {
    const store = new Map(); // key -> { value, expires, pending? }

    async function refresh(key, old) {
        try {
            const value = await load(key);
            if (value) {
                store.set(key, { value, expires: Date.now() + ttlMs });
                return value;
            }
            if (old) {
                store.set(key, { value: old, expires: Date.now() + retryMs });
                return old;
            }
            store.delete(key);
            return value;
        } catch (err) {
            if (old) {
                store.set(key, { value: old, expires: Date.now() + retryMs });
                return old;
            }
            store.delete(key);
            throw err;
        }
    }

    return function get(key) {
        const e = store.get(key);
        if (e?.pending) return e.pending;
        if (e?.value && e.expires > Date.now()) return Promise.resolve(e.value);
        const pending = refresh(key, e?.value);
        store.set(key, { value: e?.value, expires: 0, pending });
        return pending;
    };
}
