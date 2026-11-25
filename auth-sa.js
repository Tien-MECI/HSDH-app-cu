// auth-sa.js
// Xác thực Service Account — credentials CHỈ lấy từ biến môi trường.
import { google } from 'googleapis';
import { loadGoogleCredentials } from './helpers/googleCredentials.js';

export default async function authorize(scopes = ['https://www.googleapis.com/auth/spreadsheets']) {
    const creds = loadGoogleCredentials();
    const auth = new google.auth.JWT(creds.client_email, null, creds.private_key, scopes);
    await auth.authorize();
    return auth;
}
