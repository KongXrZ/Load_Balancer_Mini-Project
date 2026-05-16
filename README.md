# Load Balancer Mini Project

ตัวอย่างโปรเจกต์ Go สำหรับจำลอง `Load Balancer` ที่ทำงานตาม flow นี้:

- Boot ระบบด้วยจำนวน worker nodes เริ่มต้นจาก CLI flag เช่น `--nodes=3`
- เก็บ backend nodes ไว้ใน `Node Registry` แบบ dynamic
- กระจาย request ด้วย `Round Robin`
- Scale up/down ผ่าน `POST /scale?count=N`
- ตรวจสุขภาพ backend ทุก ๆ 5 วินาที และข้าม node ที่ตาย

## โครงสร้างการทำงาน

### Phase 1: System Boot

- `main.go` รับค่า `--nodes`
- สร้าง `loadBalancer` ที่มี registry ภายในเป็น `map + slice`
- เปิด worker nodes บน goroutines คนละ port เริ่มจาก `8081`
- register URL ของทุก node ที่พร้อมใช้งาน
- เปิด Load Balancer หลักที่ `:8000`

### Phase 2: Dynamic Scaling

- ใช้ endpoint `POST /scale?count=5`
- ถ้า scale up ระบบจะเปิด worker node ใหม่ทันทีบน port ถัดไป
- ถ้า scale down ระบบจะส่งสัญญาณผ่าน channel ไปให้ worker เรียก `Shutdown()`
- ทุกการเพิ่ม/ลด node ป้องกัน race condition ด้วย `sync.RWMutex`

### Phase 3: Request Routing

- Client ยิง request มาที่ `:8000`
- Load Balancer ตรวจ node ที่ยัง `alive`
- เลือก node ถัดไปด้วย round robin ผ่าน `atomic.AddUint64`
- forward request ด้วย `httputil.NewSingleHostReverseProxy`

### Phase 4: Health Checking

- background goroutine ใช้ `time.Ticker` ทุก 5 วินาที
- ยิง `GET /health` ไปหา worker ทุกตัว
- node ที่ตอบไม่ได้จะถูก mark เป็น `dead`
- node ที่กลับมาตอบได้จะถูก mark เป็น `alive`

## วิธีรัน

ต้องมี Go ติดตั้งก่อน จากนั้นรัน:

```bash
go run . --nodes=3
```

ถ้าต้องการเปลี่ยนพอร์ต:

```bash
go run . --nodes=4 --lb-port=8000 --worker-base-port=8081
```

## วิธีทดสอบ

ยิง request ปกติไปที่ Load Balancer:

```bash
curl http://localhost:8000/
curl http://localhost:8000/demo
```

ดูรายชื่อ nodes ปัจจุบัน:

```bash
curl http://localhost:8000/nodes
```

Scale up:

```bash
curl -X POST "http://localhost:8000/scale?count=5"
```

Scale down:

```bash
curl -X POST "http://localhost:8000/scale?count=2"
```

เช็กสุขภาพของ Load Balancer:

```bash
curl http://localhost:8000/health
```

## ตัวอย่างผลลัพธ์

เมื่อยิง `GET /` ผ่าน Load Balancer จะได้ JSON ลักษณะนี้:

```json
{
  "message": "request served by worker node",
  "nodeID": 1,
  "port": 8081,
  "method": "GET",
  "path": "/"
}
```

โดย response header จะมี `X-Backend-Node-ID` และ `X-Backend-Port` เพื่อให้เห็นว่า request ถูกส่งไป worker ตัวไหน
