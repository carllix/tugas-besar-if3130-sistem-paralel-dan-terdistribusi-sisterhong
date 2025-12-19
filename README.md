# Tugas Besar Sistem Paralel dan Terdistribusi 2025

# SisterHong - K1

## Deskripsi

Proyek ini adalah implementasi **distributed key-value store** berbasis **Raft consensus protocol** yang dibangun menggunakan TypeScript. Proyek ini menyediakan sistem penyimpanan data terdistribusi yang fault-tolerant dengan kemampuan replikasi otomatis dan pemilihan leader.

**Raft Consensus Protocol** adalah algoritma konsensus yang dirancang untuk mengelola replicated log dalam sistem terdistribusi. Protokol ini memastikan bahwa semua node dalam cluster memiliki data yang konsisten meskipun terjadi kegagalan pada beberapa node.

### Fitur Utama

- **Raft Consensus**: Implementasi lengkap protokol Raft (leader election, log replication, heartbeat)
- **Key-Value Operations**: Operasi dasar (ping, get, set, strln, del, append)
- **Dynamic Membership**: Node dapat bergabung dan keluar dari cluster secara dinamis
- **Transaction Support**: Eksekusi multiple commands secara atomik
- **Log Compaction**: Snapshot mechanism untuk efisiensi storage
- **Client-Server Architecture**: Komunikasi via JSON-RPC over HTTP
- **Fault Tolerance**: Cluster tetap berfungsi selama mayoritas node aktif
- **Network Simulation**: Dukungan simulasi kondisi jaringan buruk menggunakan NetEm

## Anggota Kelompok

| Nama                | NIM      |
| ------------------- | -------- |
| Muhammad Alfansya   | 13523005 |
| Muhammad Dicky Isra | 13523075 |
| Carlo Angkisan      | 13523091 |

## Status Fitur

<p>Note: status bisa (selesai, setengah jadi, blm selesai)</p><br/>

| Fitur                  | Status      |
| ---------------------- | ----------- |
| Heartbeat              | Selesai |
| Leader Election        | Selesai |
| Log Replication        | Selesai |
| Membership Change      | Selesai |
| Unit Testing (bonus)   | Selesai |
| Transaction (bonus)    | Selesai |
| Log Compaciton (bonus) | Selesai |

## Instalasi

### Prerequisites

- Node.js v22 atau lebih baru
- npm

### Setup

```bash
# Clone repository
git clone https://github.com/labsister22/tugas-besar-if3130-sistem-paralel-dan-terdistribusi-sisterhong.git
cd tugas-besar-if3130-sistem-paralel-dan-terdistribusi-sisterhong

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

> Opsional: tambahkan `--public-address <ip:port>` bila alamat yang diiklankan kepada client berbeda dengan alamat internal node (contoh: menjalankan server di dalam container namun client berada di host).

### Menjalankan Client

```bash
# Tanpa server awal (connect manual)
npm run start:client

# Dengan server awal
npm run start:client -- --server 127.0.0.1:5001
```

### Menjalankan Demo dengan Docker

Setup docker-compose untuk menjalankan multi-node cluster.

```bash
docker compose up --build
```

Perintah tersebut menjalankan empat node (node1 leader awal, node2-node4 follower) dengan port 5001-5004 yang diekspos ke host. Setiap node mengiklankan alamat publik `127.0.0.1:<port>` sehingga client di host dapat langsung terhubung. Gunakan client lokal:

```bash
npm run start:client -- --server 127.0.0.1:5001
```

Variabel lingkungan penting pada `docker-compose.yml`:

- `NODE_IP`: alamat internal yang digunakan antar-node (default = hostname layanan Docker).
- `NODE_PORT`: port RPC internal.
- `CONTACT_ADDRESS`: alamat leader yang dijadikan kontak saat join cluster (opsional).
- `PUBLIC_ADDRESS`: alamat yang diumumkan ke client (misal `127.0.0.1:5001` di host).

Untuk menghentikan semua kontainer dan menghapus data persisten (logs & snapshots):

```bash
docker compose down -v
```

### Simulasi Jaringan Buruk (NetEm)

Gunakan `tc netem` untuk meniru kondisi jaringan yang tidak stabil pada cluster Docker. Semua kontainer sudah diberikan kemampuan `NET_ADMIN`, sehingga perintah berikut bisa dijalankan langsung:

```bash
# Terapkan profil default pada satu kontainer
docker exec raft-node1 sh -c 'tc qdisc replace dev eth0 root netem \
  delay 100ms 50ms \
  reorder 8% \
  corrupt 5% \
  duplicate 2% 5% \
  loss 5%'

# Hapus impairment dari kontainer tersebut
docker exec raft-node1 sh -c 'tc qdisc del dev eth0 root'
```

Script `scripts/netem.sh` mempermudah penerapan aturan tersebut ke banyak kontainer sekaligus.

```bash
# Terapkan profil default ke semua kontainer compose
./scripts/netem.sh apply

# Terapkan hanya ke node tertentu
./scripts/netem.sh apply raft-node2 raft-node3

# Gunakan profil khusus (override via NETEM_CMD env)
NETEM_CMD=$'tc qdisc replace dev eth0 root netem \\\\
  delay 200ms 100ms \\\\
  loss 10%' ./scripts/netem.sh apply raft-node4

# Hapus semua impairment
./scripts/netem.sh clear
./scripts/netem.sh clear raft-node2
```

Script menerima nama kontainer apa pun (mis. `docker ps --format '{{.Names}}'`). Bila parameter dikosongkan maka seluruh kontainer default (`raft-node1`–`raft-node4`) akan disentuh. Perintah `clear` melakukan `tc qdisc del dev eth0 root` untuk memulihkan jaringan normal.

### Perintah Client

```
connect <ip:port>        Connect ke server
ping                     Cek koneksi (returns PONG)
get <key>                Ambil value berdasarkan key
set <key> <value>        Set key-value pair
strln <key>              Dapatkan panjang string value
del <key>                Hapus key (returns deleted value)
append <key> <value>     Append ke value yang ada
transaction "<cmds>"     Execute transaction (cmds separated by ;)
log                      Lihat log entries dari leader
cluster                  Lihat daftar node cluster dan leader
add <ip:port>            Tambah node ke cluster
remove <ip:port>         Hapus node dari cluster
connect_node <ip:port>   Connect langsung ke node tertentu
disconnect               Putuskan koneksi dari server aktif
help / ?                 Tampilkan daftar perintah
exit / quit              Keluar dari client
```

---

## Testing

### Menjalankan Test

```bash
# Jalankan semua test
npm test

# Jalankan unit test saja
npm run test:unit

# Jalankan integration test saja
npm run test:integration

# Jalankan integration test dengan proses & port asli
RUN_REAL_CLUSTER=1 npm run test:integration

# Jalankan test dengan coverage report
npm run test:coverage

# Jalankan test dalam watch mode (auto-rerun saat ada perubahan)
npm run test:watch
```

> **Catatan:** Real-process integration test memakai `ts-node` untuk menjalankan beberapa server sungguhan melalui TCP port.
> Test tersebut otomatis di-skip di lingkungan CI / sandbox dan hanya aktif bila `RUN_REAL_CLUSTER=1` diset ketika menjalankan Jest.
