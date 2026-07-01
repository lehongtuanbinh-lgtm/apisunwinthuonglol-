const WebSocket = require('ws');
const express = require('express');
const cors = require('cors');
const os = require('os');
const fs = require('fs'); 
const path = require('path'); 

const app = express();
app.use(cors());
const PORT = process.env.PORT || 3001;

// --- HỆ THỐNG LƯU TRỮ LỊCH SỬ DÀI HẠN & AN TOÀN ---
const HISTORY_FILE = path.join(__dirname, 'history.json');

// Hàm tải lịch sử từ file (chạy đồng bộ khi khởi động server)
function loadHistory() {
    try {
        if (fs.existsSync(HISTORY_FILE)) {
            const data = fs.readFileSync(HISTORY_FILE, 'utf8');
            let parsedData = JSON.parse(data);
            
            // Đảm bảo khi khởi động lên luôn sắp xếp chuẩn xác và lấy đúng 10 phiên gần nhất
            if (Array.isArray(parsedData)) {
                parsedData.sort((a, b) => b.Phien - a.Phien);
                if (parsedData.length > 10) {
                    parsedData = parsedData.slice(0, 10);
                }
                return parsedData;
            }
        }
    } catch (err) {
        console.error('[❌] Lỗi đọc file lịch sử:', err.message);
    }
    return []; 
}

// Hàm lưu lịch sử xử lý Bất Đồng Bộ (Tránh nghẽn Event Loop làm rớt gói tin WebSocket)
function saveHistory(historyArray) {
    const tempFile = HISTORY_FILE + '.tmp';
    fs.writeFile(tempFile, JSON.stringify(historyArray, null, 4), 'utf8', (err) => {
        if (err) {
            console.error('[❌] Lỗi ghi file tạm:', err.message);
            return;
        }
        fs.rename(tempFile, HISTORY_FILE, (renameErr) => {
            if (renameErr) console.error('[❌] Lỗi lưu file lịch sử:', renameErr.message);
        });
    });
}

// Khởi tạo biến lưu trữ toàn bộ lịch sử trong RAM từ file cũ
let sessionHistory = loadHistory();
// ---------------------------------

let apiResponseData = {
    "Phien": null,
    "Xuc_xac_1": null,
    "Xuc_xac_2": null,
    "Xuc_xac_3": null,
    "Tong": null,
    "Ket_qua": "",
    "id": "Vi Long Elite",
    "contact": "@cskhvilong",
    "server_time": new Date().toISOString()
};

let currentSessionId = null;

const WEBSOCKET_URL = "wss://websocket.azhkthg1.net/websocket?token=eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJhbW91bnQiOjAsInVzZXJuYW1lIjoiU0NfYXBpc3Vud2luMTIzIn0.hgrRbSV6vnBwJMg9ZFtbx3rRu9mX_hZMZ_m5gMNhkw0";
const WS_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
    "Origin": "https://play.sun.vin"
};
const RECONNECT_DELAY = 1000; // Thời gian thiết lập lại kết nối nhanh chóng khi đứt mạng
const PING_INTERVAL = 15000;

const initialMessages = [
    [
        1,
        "MiniGame",
        "GM_apivopnhaan",
        "WangLin",
        {
            "info": "{\"ipAddress\":\"113.185.45.88\",\"wsToken\":\"eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJnZW5kZXIiOjAsImNhblZpZXdTdGF0IjpmYWxzZSwiZGlzcGxheU5hbWUiOiJwbGFtYW1hIiwiYm90IjowLCJpc01lcmNoYW50IjpmYWxzZSwidmVyaWZpZWRCYW5rQWNjb3VudCI6ZmFsc2UsInBsYXlFdmVudExvYmJ5IjpmYWxzZSwiY3VzdG9tZXJJZCI6MzMxNDgxMTYyLCJhZmZJZCI6IkdFTVdJTiIsImJhbm5lZCI6ZmFsc2UsImJyYW5kIjoiZ2VtIiwidGltZXN0YW1wIjoxNzY2NDc0NzgwMDA2LCJsb2NrR2FtZXMiOltdLCJhbW91bnQiOjAsImxvY2tDaGF0IjpmYWxzZSwicGhvbmVWZXJpZmllZCI6ZmFsc2UsImlwQWRkcmVzcyI6IjExMy4xODUuNDUuODgiLCJtdXRlIjpmYWxzZSwiYXZhdGFyIjoiaHR0cHM6Ly9pbWFnZXMuc3dpbnNob3AubmV0L2ltYWdlcy9hdmF0YXIvYXZhdGFyXzE4LnBuZyIsInBsYXRmb3JtSWQiOjUsInVzZXJJZCI6IjZhOGI0ZDM4LTFlYzEtNDUxYi1hYTA1LWYyZDkwYWFhNGM1MCIsInJlZ1RpbWUiOjE3NjY0NzQ3NTEzOTEsInBob25lIjoiIiwiZGVwb3NpdCI6ZmFsc2UsInVzZXJuYW1lIjoiR01fYXBpdm9wbmhhYW4ifQ.YFOscbeojWNlRo7490BtlzkDGYmwVpnlgOoh04oCJy4\",\"locale\":\"vi\",\"userId\":\"6a8b4d38-1ec1-451b-aa05-f2d90aaa4c50\",\"username\":\"GM_apivopnhaan\",\"timestamp\":1766474780007,\"refreshToken\":\"63d5c9be0c494b74b53ba150d69039fd.7592f06d63974473b4aaa1ea849b2940\"}",
            "signature": "66772A1641AA8B18BD99207CE448EA00ECA6D8A4D457C1FF13AB092C22C8DECF0C0014971639A0FBA9984701A91FCCBE3056ABC1BE1541D1C198AA18AF3C45595AF6601F8B048947ADF8F48A9E3E074162F9BA3E6C0F7543D38BD54FD4C0A2C56D19716CC5353BBC73D12C3A92F78C833F4EFFDC4AB99E55C77AD2CDFA91E296"
        }
    ],
    [6, "MiniGame", "taixiuPlugin", { cmd: 1005 }],
    [6, "MiniGame", "lobbyPlugin", { cmd: 10001 }]
];

let ws = null;
let pingInterval = null;
let reconnectTimeout = null;
let connectionTimeout = null;

process.on('uncaughtException', (err) => {
    console.error('[CRITICAL] Uncaught Exception:', err);
});
process.on('unhandledRejection', (reason, promise) => {
    console.error('[CRITICAL] Unhandled Rejection at:', promise, 'reason:', reason);
});

const getNetworkInfo = () => {
    const interfaces = os.networkInterfaces();
    let localIP = '127.0.0.1';
    
    for (const ifaceName in interfaces) {
        for (const iface of interfaces[ifaceName]) {
            if (!iface.internal && iface.family === 'IPv4') {
                localIP = iface.address;
                break;
            }
        }
    }
    return { localIP };
};

function heartbeat() {
    clearTimeout(connectionTimeout);
    connectionTimeout = setTimeout(() => {
        if (ws) {
            console.log('[⚠️] Kết nối bị treo ngầm, đang thực hiện kết nối lại tức thì...');
            ws.terminate();
        }
    }, PING_INTERVAL + 5000);
}

function connectWebSocket() {
    if (ws) {
        ws.removeAllListeners();
        ws.terminate(); 
    }

    ws = new WebSocket(WEBSOCKET_URL, { headers: WS_HEADERS });

    ws.on('open', () => {
        console.log('[✅] WebSocket connected to Sun.Win');
        heartbeat(); 
        
        initialMessages.forEach((msg, i) => {
            setTimeout(() => {
                if (ws && ws.readyState === WebSocket.OPEN) {
                    ws.send(JSON.stringify(msg));
                }
            }, i * 600);
        });

        clearInterval(pingInterval);
        pingInterval = setInterval(() => {
            if (ws && ws.readyState === WebSocket.OPEN) {
                ws.ping();
            }
        }, PING_INTERVAL);
    });

    ws.on('ping', heartbeat);
    ws.on('pong', heartbeat);

    ws.on('message', (message) => {
        heartbeat(); 
        try {
            const data = JSON.parse(message);

            if (!Array.isArray(data) || typeof data[1] !== 'object') {
                return;
            }

            const { cmd, sid, d1, d2, d3, gBB } = data[1];

            if (cmd === 1008 && sid) {
                currentSessionId = sid;
                console.log(`[🎮] Đang chờ kết quả phiên: ${sid}`);
            }

            // TỰ ĐỘNG KHÔI PHỤC VÀ ĐIỀN ĐẦY ĐỦ LỊCH SỬ TỪ CMD 1005 KHI RECONNECT (CHỐNG MẤT PHIÊN KHI TREO LÂU)
            if (cmd === 1005 && data[1].data) {
                try {
                    const historyList = Array.isArray(data[1].data) ? data[1].data : JSON.parse(data[1].data);
                    if (Array.isArray(historyList)) {
                        historyList.forEach(item => {
                            const phienH = item.sid || item.Phien || item.id || item.session;
                            const dice1 = item.d1 !== undefined ? item.d1 : (item.Xuc_xac_1 !== undefined ? item.Xuc_xac_1 : null);
                            const dice2 = item.d2 !== undefined ? item.d2 : (item.Xuc_xac_2 !== undefined ? item.Xuc_xac_2 : null);
                            const dice3 = item.d3 !== undefined ? item.d3 : (item.Xuc_xac_3 !== undefined ? item.Xuc_xac_3 : null);
                            
                            if (phienH && dice1 !== null && dice2 !== null && dice3 !== null) {
                                const totalH = dice1 + dice2 + dice3;
                                const resultH = (totalH > 10) ? "Tài" : "Xỉu";
                                
                                // Quét toàn bộ mảng xem đã tồn tại phiên này chưa, nếu chưa có thì thêm vào ngay
                                if (!sessionHistory.some(h => h.Phien === phienH)) {
                                    sessionHistory.push({
                                        "Phien": phienH,
                                        "Xuc_xac_1": dice1,
                                        "Xuc_xac_2": dice2,
                                        "Xuc_xac_3": dice3,
                                        "Tong": totalH,
                                        "Ket_qua": resultH,
                                        "Time": item.Time || item.time || Date.now()
                                    });
                                }
                            }
                        });
                        
                        // Sắp xếp giảm dần từ phiên mới nhất đến cũ nhất
                        sessionHistory.sort((a, b) => b.Phien - a.Phien);
                        
                        // Giới hạn chuẩn xác 10 phiên
                        if (sessionHistory.length > 10) {
                            sessionHistory = sessionHistory.slice(0, 10);
                        }
                        saveHistory(sessionHistory);
                    }
                } catch (errH) {
                    // Bỏ qua cấu trúc thô lỗi
                }
            }

            // XỬ LÝ PHIÊN LIVE THỜI GIAN THỰC (ĐÃ FIX LỖI CHECK SÓT DỮ LIỆU)
            if (cmd === 1003) {
                // SỬA LỖI ĐỌC SÓT: Trích xuất linh hoạt, quét dữ liệu root lẫn dữ liệu bọc trong cấu trúc gBB của Sunwin
                const dice1 = d1 !== undefined ? d1 : (gBB && gBB.d1 !== undefined ? gBB.d1 : null);
                const dice2 = d2 !== undefined ? d2 : (gBB && gBB.d2 !== undefined ? gBB.d2 : null);
                const dice3 = d3 !== undefined ? d3 : (gBB && gBB.d3 !== undefined ? gBB.d3 : null);

                // Nếu không bóc tách được xúc xắc thì dừng để chờ gói đầy đủ tiếp theo
                if (dice1 === null || dice2 === null || dice3 === null) return;

                const total = dice1 + dice2 + dice3;
                const result = (total > 10) ? "Tài" : "Xỉu";

                let phienLuu = sid || (gBB && gBB.sid) || currentSessionId;
                if (!phienLuu && sessionHistory.length > 0) {
                    phienLuu = sessionHistory[0].Phien + 1; 
                }

                if (!phienLuu) return;

                // CHỐNG SPAM TRÙNG PHIÊN TUYỆT ĐỐI: Quét toàn mảng xem phiên đã được render chưa, trùng sẽ bỏ qua ngay lập tức
                if (sessionHistory.some(item => item.Phien === phienLuu)) {
                    return; 
                }

                apiResponseData = {
                    "Phien": phienLuu,
                    "Xuc_xac_1": dice1,
                    "Xuc_xac_2": dice2,
                    "Xuc_xac_3": dice3,
                    "Tong": total,
                    "Ket_qua": result,
                    "id": "Vi Long Elite",
                    "contact": "@cskhvilong",
                    "server_time": new Date().toISOString()
                };
                
                const historyEntry = {
                    "Phien": phienLuu,
                    "Xuc_xac_1": dice1,
                    "Xuc_xac_2": dice2,
                    "Xuc_xac_3": dice3,
                    "Tong": total,
                    "Ket_qua": result,
                    "Time": Date.now() 
                };
                
                // THÊM PHIÊN MỚI VÀO ĐẦU MẢNG ĐỂ HIỂN THỊ TRÊN CÙNG
                sessionHistory.unshift(historyEntry);

                // ĐẢM BẢO SẮP XẾP CHUẨN GIẢM DẦN THEO MÃ PHIÊN
                sessionHistory.sort((a, b) => b.Phien - a.Phien);

                // QUẢN LÝ CUỐN CHIẾU 10 PHIÊN: Tự động cắt bỏ chuẩn xác 1 phần tử cũ nhất ở cuối mảng khi thêm mới
                if (sessionHistory.length > 10) {
                    sessionHistory = sessionHistory.slice(0, 10);
                }

                saveHistory(sessionHistory); 
                
                console.log(`[🎲] Đã ghi nhận Phiên ${phienLuu}: ${dice1}-${dice2}-${dice3} = ${total} (${result}) - Tổng bộ nhớ: ${sessionHistory.length} phiên`);
            }
        } catch (e) {
            console.error('[❌] Lỗi xử lý message:', e.message);
        }
    });

    ws.on('close', (code, reason) => {
        console.log(`[🔌] WebSocket closed. Code: ${code}. Đang tiến hành Reconnect...`);
        clearInterval(pingInterval);
        clearTimeout(connectionTimeout);
        clearTimeout(reconnectTimeout);
        reconnectTimeout = setTimeout(connectWebSocket, RECONNECT_DELAY);
    });

    ws.on('error', (err) => {
        console.error('[❌] WebSocket error:', err.message);
        ws.terminate();
    });
}

// LẤY DỮ LIỆU PHIÊN HIỆN TẠI GẦN NHẤT
app.get('/api/ditmemaysun', (req, res) => {
    res.json(apiResponseData);
});

// LẤY TOÀN BỘ LỊCH SỬ CHUẨN SẠCH SẼ - KHÔNG DÒNG LINH TINH (HIỂN THỊ GỌN GÀNG ĐÚNG MẢNG JSON BẠN CẦN)
app.get('/api/lichsu', (req, res) => {
    res.json(sessionHistory);
});

// ĐỒNG BỘ ĐỊNH DẠNG SẠCH SẼ CHO TOÀN BỘ CÁC ROUTE KHÁC ĐỂ TRÁNH LỖI PHẦN MỀM ĐỌC DỮ LIỆU
app.get('/api/sun', (req, res) => {
    res.json(sessionHistory);
});

app.get('/api/history', (req, res) => {
    res.json(sessionHistory);
});

app.get('/api/health', (req, res) => {
    res.json({
        status: 'online',
        websocket: ws ? ws.readyState === WebSocket.OPEN : false,
        uptime: process.uptime(),
        connections: ws ? 'connected' : 'disconnected'
    });
});

app.get('/', (req, res) => {
    const html = `
    <!DOCTYPE html>
    <html>
    <head>
        <title>Vi Long Elite AI Analysis</title>
        <meta charset="UTF-8">
        <meta name="viewport" content="width=device-width, initial-scale=1.0">
        <style>
            body { 
                font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; 
                margin: 0; 
                padding: 20px; 
                background: #050b14; 
                color: #ffffff; 
                display: flex;
                justify-content: center;
                align-items: center;
                min-height: 100vh;
            }
            .glass-panel { 
                background: rgba(0, 30, 60, 0.4); 
                backdrop-filter: blur(12px); 
                -webkit-backdrop-filter: blur(12px);
                border: 1px solid rgba(0, 255, 255, 0.2); 
                border-radius: 16px; 
                padding: 40px; 
                box-shadow: 0 8px 32px 0 rgba(0, 0, 0, 0.37);
                text-align: center;
                width: 100%;
                max-width: 600px;
            }
            .flash-animation {
                animation: strobe 0.8s infinite alternate;
                font-size: 3em;
                font-weight: 800;
                margin: 20px 0;
            }
            .tai { color: #00ffff; }
            .xiu { color: #ff4500; }
            
            @keyframes strobe {
                0% { text-shadow: 0 0 10px currentColor, 0 0 20px currentColor; opacity: 1; }
                100% { text-shadow: 0 0 5px currentColor; opacity: 0.7; }
            }
            .info-text { color: #a0aec0; font-size: 1.1em; margin: 5px 0; }
            .badge {
                display: inline-block;
                padding: 5px 15px;
                border-radius: 20px;
                background: rgba(0, 255, 255, 0.1);
                border: 1px solid rgba(0, 255, 255, 0.3);
                color: #00ffff;
                margin-bottom: 20px;
            }
        </style>
    </head>
    <body>
        <div class="glass-panel">
            <div class="badge">Vi Long Elite Real-Time Analysis</div>
            
            <div id="result-display" class="flash-animation \${apiResponseData.Ket_qua === 'Tài' ? 'tai' : 'xiu'}">
                \${apiResponseData.Tong ? `\${apiResponseData.Xuc_xac_1}-\${apiResponseData.Xuc_xac_2}-\${apiResponseData.Xuc_xac_3} = \${apiResponseData.Tong} (\${apiResponseData.Ket_qua})` : 'ĐANG PHÂN TÍCH...'}
            </div>
            
            <p class="info-text" id="session-info">Phiên: \${apiResponseData.Phien || 'N/A'}</p>
            <p class="info-text">Trạng thái: <span style="color: #00ff00;">Live Connection</span></p>
            <p class="info-text" style="font-size: 0.9em; margin-top: 15px;"><a href="/api/lichsu" style="color: #00ffff; text-decoration: none;">[Xem Toàn Bộ Lịch Sử]</a></p>
        </div>
        
        <script>
            setInterval(() => {
                fetch('/api/ditmemaysun')
                    .then(res => res.json())
                    .then(data => {
                        if(data.Tong) {
                            const resultDiv = document.getElementById('result-display');
                            const sessionDiv = document.getElementById('session-info');
                            
                            resultDiv.textContent = \`\${data.Xuc_xac_1}-\${data.Xuc_xac_2}-\${data.Xuc_xac_3} = \${data.Tong} (\${data.Ket_qua})\`;
                            resultDiv.className = \`flash-animation \${data.Ket_qua === 'Tài' ? 'tai' : 'xiu'}\`;
                            sessionDiv.textContent = 'Phiên: ' + data.Phien;
                        }
                    })
                    .catch(e => console.log('Chờ kết nối...'));
            }, 1000);
        </script>
    </body>
    </html>
    `;
    
    res.send(html);
});

app.listen(PORT, '0.0.0.0', () => {
    console.log(`\n=========================================`);
    console.log(`🚀 VI LONG ELITE DATA STREAM`);
    console.log(`=========================================`);
    console.log(`📡 Port: ${PORT}`);
    console.log(`🔌 Connecting to WebSocket...`);
    console.log(`=========================================\n`);
    
    connectWebSocket();
});