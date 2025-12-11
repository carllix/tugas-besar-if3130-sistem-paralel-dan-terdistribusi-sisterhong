# Tugas Besar Sistem Paralel dan Terdistribusi 2025

# SisterHong - K1

## Anggota Kelompok

| Nama                   | NIM        |
|------------------------|------------|
| Muhammad Alfansya	     |  13523005  |
| Muhammad Dicky Isra	 |  13523075  |
| Carlo Angkisan	     |  13523091  |

## Status Fitur
<p>Note: status bisa (selesai, setengah jadi, blm selesai)</p><br/>

| Fitur               | Status       |
|---------------------|--------------|
| Heartbeat          | blm selesai  |
| Leader Election    | blm selesai  |
| Log Replication    | blm selesai  |
| Membership Change  | blm selesai  |
| Unit Testing (bonus)| blm selesai  |
| Transaction (bonus) | blm selesai  |
| Log Compaciton (bonus)| blm selesai  |

## Instalasi

### Prerequisites

- Node.js v18 atau lebih baru
- npm

### Setup

```bash
# Clone repository
git clone <repository-url>
cd raft-kv-store

# Install dependencies
npm install

# Build project
npm run build
```

---

## Cara Menjalankan

### Menjalankan Server

#### Node Pertama (Leader)

```bash
# Node pertama akan menjadi leader karena tidak ada contact address
npm run start:server -- --ip 127.0.0.1 --port 5001
```

#### Node Tambahan (Follower)

```bash
# Node kedua - join via node pertama
npm run start:server -- --ip 127.0.0.1 --port 5002 --contact 127.0.0.1:5001

# Node ketiga
npm run start:server -- --ip 127.0.0.1 --port 5003 --contact 127.0.0.1:5001

# Node keempat
npm run start:server -- --ip 127.0.0.1 --port 5004 --contact 127.0.0.1:5001
```

### Menjalankan Client

```bash
# Tanpa server awal (connect manual)
npm run start:client

# Dengan server awal
npm run start:client -- --server 127.0.0.1:5001
```

### Perintah Client

```
connect <ip:port>    Connect ke server
ping                 Cek koneksi (returns PONG)
get <key>            Ambil value berdasarkan key
set <key> <value>    Set key-value pair
strln <key>          Dapatkan panjang string value
del <key>            Hapus key (returns deleted value)
append <key> <value> Append ke value yang ada
log                  Lihat log entries dari leader
cluster              Lihat daftar node cluster dan leader
remove <ip:port>     Hapus node dari cluster
exit                 Keluar dari client
```