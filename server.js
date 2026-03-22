const express = require('express');
const Redis = require('ioredis');
const app = express();
const port = 3000;

const UBUNTU_IP = '192.168.79.129';

const cluster = new Redis.Cluster([
    { host: UBUNTU_IP, port: 6371 }
], {
    // Thử bỏ natMapper vì Redis đang trả về IP 192.168.79.129 chuẩn rồi
    redisOptions: {
        connectTimeout: 5000,
    },
    clusterRetryStrategy: (times) => Math.min(times * 100, 2000),
    scaleReads: 'slave'
});

cluster.on('connect', () => console.log('✅ Đã kết nối tới Redis Cluster!'));
cluster.on('ready', () => console.log('🚀 Cluster đã sẵn sàng nhận lệnh!')); // Đợi sự kiện này mới gọi API được
cluster.on('error', (err) => console.error('❌ Lỗi Redis:', err.message));

// Copy lại các hàm GET/SET cũ của bạn ở đây...
// Hàm lấy thông tin chi tiết của Key
async function getKeyInfo(key) {
    try {
        console.log(`--- Đang lấy info cho key: ${key} ---`);
        const slot = cluster.calculateSlot(key);
        
        // ioredis có sẵn danh sách các slots trong cluster.slots
        // Cấu trúc: [ [start, end, [master_host, master_port, id], [slave_host, slave_port, id]], ... ]
        const allSlots = cluster.slots;
        let masterPort = 'Unknown';

        for (const range of allSlots) {
            if (slot >= range[0] && slot <= range[1]) {
                // range[2] luôn là thông tin của Master cho dải slot đó
                masterPort = range[2][1]; 
                break;
            }
        }

        console.log(`Key: ${key} -> Slot: ${slot} -> Master Port: ${masterPort}`);
        return { slot, master: masterPort };
    } catch (error) {
        console.error("Lỗi trong getKeyInfo:", error);
        return { slot: 'error', master: 'error' };
    }
}

app.get('/set', async (req, res) => {
    try {
        const { key, value } = req.query;
        console.log("Đang SET...");
        await cluster.set(key, value);
        console.log("SET xong, đang lấy info...");
        const info = await getKeyInfo(key);
        res.json({ message: "Ghi thành công", ...info });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
});
app.get('/test-don-gian', async (req, res) => {
    await cluster.set('test', '123');
    const val = await cluster.get('test');
    res.send(`Kết quả: ${val}`);
});
app.get('/get', async (req, res) => {
    const { key } = req.query;
    const value = await cluster.get(key);
    
    // Kiểm tra xem lệnh GET vừa rồi thực tế chạy ở node nào
    // Lưu ý: ioredis xử lý ngầm, ta lấy thông tin slot để biết nó thuộc shard nào
    const info = await getKeyInfo(key);
    res.json({ 
        message: "Đọc thành công", 
        value, 
        shard_slot: info.slot,
        primary_master_port: info.master,
        note: "Lệnh READ có thể đã chạy trên Slave của Port này nếu scaleReads='slave'"
    });
});
// (Giữ nguyên phần logic app.get('/set') và app.get('/get') phía trên)

app.listen(port, () => console.log(`🚀 App đang chạy tại http://localhost:${port}`));