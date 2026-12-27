# SOASHH Multiplayer Server

## Deploy lên Render
1. Giải nén ZIP này.
2. Đưa 3 file `server.js`, `package.json`, `README.md` lên một GitHub repository riêng.
3. Trên Render chọn **New +** -> **Web Service**.
4. Kết nối GitHub repository vừa tạo.
5. Chọn:
   - Runtime: Node
   - Build Command: `npm install`
   - Start Command: `npm start`
   - Instance type: Free (để thử nghiệm)
6. Deploy. Khi thành công, Render cấp URL dạng `https://ten-dich-vu.onrender.com`.
7. Mở `https://ten-dich-vu.onrender.com/health`. Kết quả đúng sẽ có JSON `ok: true`.

## Kết nối game
Trong `index.html` của game, thay `YOUR-RENDER-SERVICE` bằng tên dịch vụ Render thật:
`const ONLINE='wss://YOUR-RENDER-SERVICE.onrender.com';`

Không thêm `https://` sau `wss://`. Ví dụ đúng:
`wss://soashh-multiplayer.onrender.com`

## Ghi chú
- Server dùng WebSocket thuần (`ws`), không dùng Socket.IO.
- WebSocket không dùng CORS preflight giống fetch/XHR. Thư viện `ws` mặc định không chặn Origin; cần thêm kiểm soát Origin riêng nếu muốn giới hạn.
- Gói ZIP này chỉ dành cho server Render, không upload ZIP này làm game HTML trên itch.io.
