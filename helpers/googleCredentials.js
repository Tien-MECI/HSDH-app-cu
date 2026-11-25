// helpers/googleCredentials.js
// Tải thông tin Service Account CHỈ từ biến môi trường — không bao giờ đọc file JSON key trong repo.
//
// Hỗ trợ (theo thứ tự ưu tiên):
//   1. GOOGLE_CLIENT_EMAIL + GOOGLE_PRIVATE_KEY   (khuyến nghị trên Render)
//   2. GOOGLE_CREDENTIALS_JSON                      (chuỗi JSON thô HOẶC base64 của JSON)
//   3. GOOGLE_CREDENTIALS_B64                       (base64 của JSON)
//   4. GOOGLE_SERVICE_ACCOUNT_JSON                  (JSON thô hoặc base64 — dự phòng)

function normalizePrivateKey(key) {
    return String(key || "")
        .replace(/^"|"$/g, "") // bỏ dấu nháy nếu dán nguyên cả "..."
        .replace(/\\n/g, "\n")
        .trim();
}

function parseJsonOrBase64(raw, varName) {
    const text = raw.trim();
    try {
        return JSON.parse(text.startsWith("{") ? text : Buffer.from(text, "base64").toString("utf-8"));
    } catch {
        throw new Error(`❌ ${varName} không phải JSON hoặc base64 JSON hợp lệ`);
    }
}

export function loadGoogleCredentials(env = process.env) {
    let clientEmail;
    let privateKey;

    if (env.GOOGLE_CLIENT_EMAIL && env.GOOGLE_PRIVATE_KEY) {
        clientEmail = env.GOOGLE_CLIENT_EMAIL.trim();
        privateKey = env.GOOGLE_PRIVATE_KEY;
    } else if (env.GOOGLE_CREDENTIALS_JSON || env.GOOGLE_CREDENTIALS_B64 || env.GOOGLE_SERVICE_ACCOUNT_JSON) {
        const varName = ["GOOGLE_CREDENTIALS_JSON", "GOOGLE_CREDENTIALS_B64", "GOOGLE_SERVICE_ACCOUNT_JSON"].find((k) => env[k]);
        const json = parseJsonOrBase64(env[varName], varName);
        clientEmail = json.client_email;
        privateKey = json.private_key;
    } else {
        throw new Error(
            "❌ Thiếu thông tin Google Service Account. Đặt GOOGLE_CLIENT_EMAIL + GOOGLE_PRIVATE_KEY " +
                "(hoặc GOOGLE_CREDENTIALS_JSON) trong biến môi trường."
        );
    }

    privateKey = normalizePrivateKey(privateKey);
    if (!clientEmail || !privateKey.includes("PRIVATE KEY")) {
        throw new Error("❌ Thông tin Google Service Account không hợp lệ (thiếu client_email hoặc private_key)");
    }

    return { client_email: clientEmail, private_key: privateKey };
}
