# Panduan Pengujian P2P (Single VPS)

Dokumen ini menjelaskan cara menguji fungsionalitas P2P menggunakan dua instance engine pada satu mesin (VPS).

## Persiapan

Pastikan binary sudah di-build dan berada di folder `bin/`:
```bash
go build -o bin/p2p-engine main.go
```

## Langkah-langkah Pengujian

### 1. Jalankan Node Pertama
Buka terminal dan jalankan node pertama pada port API `8080`.
```bash
./bin/p2p-engine -port 8080
```

### 2. Jalankan Node Kedua
Buka terminal baru (atau jalankan di background) dan jalankan node kedua pada port API `8081`. Gunakan `-p2p-port 0` agar libp2p menggunakan port random yang tersedia.
```bash
./bin/p2p-engine -port 8081 -p2p-port 0
```

### 3. Verifikasi Status dan Koneksi
Tunggu beberapa detik agar kedua node saling menemukan (discovery). Cek status dan daftar peer dari node kedua:
```bash
# Cek status node 2
curl http://127.0.0.1:8081/status

# Cek daftar peer node 2 (pastikan ID node 1 muncul di sini)
curl http://127.0.0.1:8081/peers
```

### 4. Broadcast Pesan dari Node 1
Kirim pesan dari node pertama (port 8080):
```bash
curl -X POST http://127.0.0.1:8080/broadcast \
     -H "Content-Type: application/json" \
     -d '{"message": "Halo dari Node 1", "sender": "node-1"}'
```

### 5. Ambil Pesan di Node 2
Cek apakah pesan tersebut diterima oleh node kedua (port 8081):
```bash
curl http://127.0.0.1:8081/messages
```
Output yang diharapkan adalah array JSON berisi pesan yang dikirim tadi.

## Tips
- Jika kedua node tidak saling menemukan, pastikan VPS memiliki akses internet untuk menghubungi bootstrap nodes libp2p.
- Gunakan perintah `tail -f` pada log jika Anda mengarahkan output ke file untuk melihat proses discovery secara real-time.
