const express = require('express');
const Redis = require('ioredis');
const app = express();
const port = 3000;

// Thay thế bằng IP máy ảo Ubuntu của bạn
const UBUNTU_IP = '192.168.79.129'; 

const cluster = new Redis.Cluster([
    { host: UBUNTU_IP, port: 6371 }
], {
    // Ép ioredis luôn dùng IP Public của VM thay vì IP nội bộ Docker
    natMapper: {
        [`172.18.0.2:6379`]: { host: UBUNTU_IP, port: 6371 },
        [`172.18.0.3:6379`]: { host: UBUNTU_IP, port: 6372 },
        // ... (Tự động hóa bằng cách dùng dns hoặc cấu hình thủ công nếu lỗi kết nối)
    },
    redisOptions: { showFriendlyErrorStack: true },
    scaleReads: 'slave' // Cho phép đọc từ Slave
});

// Hàm lấy thông tin chi tiết của Key
async function getKeyInfo(key) {
    const slot = cluster.calculateSlot(key);
    // Lấy thông tin node đang chứa slot này
    const nodes = cluster.nodes('master');
    let targetNode = null;
    
    // Tìm master giữ slot
    for(const node of nodes) {
        const slots = await node.cluster('slots');
        const isMasterOfSlot = slots.some(s => slot >= s[0] && slot <= s[1]);
        if(isMasterOfSlot) {
            targetNode = node.options;
            break;
        }
    }
    return { slot, master: targetNode.port };
}

app.get('/set', async (req, res) => {
    const { key, value } = req.query;
    await cluster.set(key, value);
    const info = await getKeyInfo(key);
    res.json({ message: "Ghi thành công", key, value, ...info, role: "MASTER" });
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

app.listen(port, () => console.log(`App listening at http://localhost:${port}`));