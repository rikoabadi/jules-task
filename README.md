# P2P Middleware Engine (Language-Agnostic)

P2P Middleware Engine yang dibangun menggunakan Go dan libp2p. Engine ini berjalan sebagai background service dan menyediakan REST API lokal untuk komunikasi dengan frontend apa pun.

## Fitur
- **libp2p Core**: Menggunakan TCP transport dengan enkripsi Noise/TLS secara default.
- **Peer Discovery**: Menggunakan Kademlia DHT dengan namespace `p2p-universal-v1`.
- **GossipSub**: Dukungan broadcast pesan ke seluruh jaringan.
- **REST API**: Endpoint lokal di `127.0.0.1:8080` untuk integrasi mudah dengan bahasa pemrograman lain.
- **Modular**: Kode terstruktur untuk kemudahan penambahan fitur di masa depan (e.g., Tor transport).

## REST API Endpoints

- **GET /status**: Mengembalikan ID Node, jumlah koneksi, dan status network.
- **GET /peers**: Mengembalikan daftar ID Peer yang ditemukan dalam format JSON array.
- **POST /broadcast**: Mengirim pesan JSON ke seluruh jaringan melalui GossipSub.
- **POST /shutdown**: Mematikan engine secara aman (graceful shutdown).

## Instruksi Kompilasi

Pastikan Anda memiliki [Go](https://go.dev/dl/) terinstal di sistem Anda.

### Windows
```bash
GOOS=windows GOARCH=amd64 go build -o p2p-engine.exe main.go
```

### Linux
```bash
GOOS=linux GOARCH=amd64 go build -o p2p-engine main.go
```

### macOS (Intel)
```bash
GOOS=darwin GOARCH=amd64 go build -o p2p-engine main.go
```

### macOS (Apple Silicon - M1/M2/M3)
```bash
GOOS=darwin GOARCH=arm64 go build -o p2p-engine main.go
```

## Cara Menjalankan
1. Build binary sesuai sistem operasi Anda.
2. Jalankan binary tersebut: `./p2p-engine` (Linux/macOS) atau `p2p-engine.exe` (Windows).
3. Akses API melalui `http://127.0.0.1:8080`.
