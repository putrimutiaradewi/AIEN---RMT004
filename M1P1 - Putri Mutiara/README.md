# Milestone P1M1 --- Omnichannel Retail Data Pipeline

**Implementasi Pipeline Data Bronze, Silver, dan Gold**

## 1. Gambaran Umum

Proyek ini merupakan implementasi pipeline pengolahan data untuk
kebutuhan analitik perusahaan retail omnichannel. Sumber data berasal
dari data lake di Google Drive, kemudian diproses secara bertahap hingga
menghasilkan dataset analitik yang siap digunakan.

Proses pengolahan mencakup pemuatan data mentah, transformasi dan
validasi, pemeriksaan kualitas data, hingga pembentukan tabel analitik.
Seluruh tahapan tersebut dijalankan dan dikendalikan melalui Apache
Airflow menggunakan DAG yang berada di `dags/dag.py`.

Hasil akhir pipeline disimpan dalam PostgreSQL dan digunakan sebagai
sumber data bagi NL-to-SQL engine serta antarmuka analitik.

**Alur pemrosesan data:**

``` text
Google Drive
     |
     v
  data/raw/
     |
     v
   Bronze
     |
     v
   Silver
     |
     v
 Quality Gate
     |
     v
    Gold
     |
     v
NL-to-SQL Engine + UI
```

## 2. Komponen dan Struktur Proyek

Implementasi ini berfokus pada artefak pipeline. Beberapa komponen
pendukung, seperti kontrak Gold (`gold.sql`), koneksi database
(`shared/db.py`), engine, UI, serta `docker-compose.yml`, tetap
menggunakan komponen dari proyek starter.

Berikut file utama yang ditambahkan atau digunakan dalam implementasi:

``` text
dags/
└── dag.py                         # Pengaturan alur eksekusi Airflow

database/
└── schemas/
    ├── bronze.sql                 # Struktur penyimpanan data mentah
    ├── silver.sql                 # Struktur silver.records dan 19 tabel typed
    └── ops.sql                    # Metadata eksekusi dan quality check

pipelines/
    ├── common.py                  # Validasi sumber, raw data, dan run tracking
    ├── bronze/
    │   └── build_bronze.py        # Proses pemuatan Bronze
    ├── silver/
    │   └── build_silver.py        # Normalisasi dan validasi Silver
    ├── quality_gate.py            # Pemeriksaan kualitas sebelum Gold
    └── gold/
        └── build_gold.py          # Pembentukan Gold dan reconciliation

evidence/
                                   # Bukti eksekusi Airflow dan contoh query
```

## 3. Persiapan dan Instalasi

### Kebutuhan awal

Sebelum menjalankan pipeline, pastikan perangkat telah memiliki:

-   Docker.
-   Docker Compose.
-   Direktori proyek yang memuat file starter beserta seluruh
    implementasi repository ini.

### Langkah menjalankan proyek

**Langkah 1 --- Menyiapkan dataset**

Unduh seluruh file dari folder Google Drive yang disediakan, kemudian
tempatkan di direktori `data/raw/`.

Pastikan pembagian folder mengikuti struktur berikut:

``` text
data/raw/
├── operational/
├── events/
├── inventory/
└── reference/
```

Total dataset yang perlu disiapkan adalah 19 file. File `manifest.json`
tidak menjadi persyaratan untuk menjalankan pipeline.

**Langkah 2 --- Mengaktifkan seluruh layanan**

Jalankan perintah berikut dari direktori utama proyek:

``` bash
docker compose up -d --build
```

Setelah proses selesai, layanan berikut akan tersedia:

  Komponen          Port
  --------------- ------
  PostgreSQL        5432
  Airflow           8080
  NL-to-SQL API     8000
  UI                8501

**Langkah 3 --- Mengakses Airflow**

Buka alamat berikut melalui browser:

`http://localhost:8081`

Gunakan akun `admin`. Password dapat diperoleh melalui perintah:

``` bash
docker compose exec airflow cat /opt/airflow-home/standalone_admin_password.txt
```

**Langkah 4 --- Menjalankan pipeline**

Pada halaman Airflow, cari DAG dengan nama:

`omnichannel_retail_p1m1`

Lakukan aktivasi DAG melalui tombol *Unpause*, kemudian jalankan
menggunakan fitur *Trigger*.

DAG ini tidak menggunakan jadwal otomatis sehingga eksekusi harus
dimulai secara manual.

Waktu penyelesaian pipeline diperkirakan sekitar 2 menit. Keberhasilan
eksekusi ditandai dengan seluruh tujuh task berstatus hijau.

**Langkah 5 --- Memastikan hasil pemrosesan**

Untuk memastikan tabel Gold berhasil dibuat, jalankan query berikut:

``` bash
docker compose exec postgres psql -U retail -d retail_analytics -c "SELECT COUNT(*) FROM gold.order_360"
```

**Langkah 6 --- Mengakses hasil analitik**

Buka UI melalui:

`http://localhost:8501`

Beberapa contoh pertanyaan yang dapat digunakan untuk mencoba NL-to-SQL
tersedia pada:

`evidence/sample_engine_queries.md`

### Menjalankan pipeline kembali

Pipeline dirancang agar dapat dieksekusi berulang tanpa menghasilkan
duplikasi data. Proses Bronze, Silver, maupun Gold akan menghasilkan
kondisi data yang konsisten ketika DAG dijalankan kembali.

Jika ingin menginisialisasi ulang database dari kondisi kosong, gunakan:

``` bash
docker compose down -v
```

**Perhatian:** Perintah tersebut menghapus volume database beserta data
yang tersimpan di dalamnya.

## 4. Mekanisme Eksekusi Airflow

Seluruh proses dijalankan melalui satu DAG dengan urutan task sebagai
berikut:

``` text
validate_raw
     |
     v
initialize_schemas
     |
     v
load_bronze
     |
     v
build_silver
     |
     v
quality_gate
     |
     v
build_gold
     |
     v
validate_gold_and_record
```

Setiap tahapan menggunakan satu `pipeline_run_id` yang sama sebagai
identitas eksekusi. Dengan demikian, keterkaitan antarproses dapat
ditelusuri melalui metadata yang tersimpan pada schema `ops`.

Informasi yang dicatat meliputi status task, jumlah record yang
diproses, serta error yang muncul selama eksekusi.

Salah satu mekanisme pengaman pipeline berada pada tahap `quality_gate`.
Apabila pemeriksaan kualitas tidak berhasil, proses pembentukan Gold
akan dihentikan sehingga data yang belum memenuhi persyaratan tidak
diteruskan ke tahap analitik.

## 5. Arsitektur dan Pengolahan Data

### 5.1 Bronze Layer

Bronze berfungsi sebagai tempat penyimpanan bukti data sumber sebelum
dilakukan transformasi.

Seluruh payload asli disimpan menggunakan format JSONB tanpa mengubah
isi sumber. Setiap record dilengkapi informasi pendukung berupa:

-   Nama file sumber.
-   Nomor baris.
-   Source record ID.
-   Checksum.
-   Identitas pipeline run.

Pada tahap ini tidak dilakukan join, deduplikasi, maupun perhitungan
metrik bisnis.

Record yang tidak valid maupun memiliki duplikasi tetap dipertahankan.
Hal ini bertujuan menjaga bukti data asli agar proses berikutnya tetap
memiliki sumber yang dapat ditelusuri.

### 5.2 Silver Layer

Silver merupakan tahap pengolahan data yang mengubah data mentah menjadi
struktur yang lebih konsisten dan dapat digunakan untuk kebutuhan
analitik.

Implementasinya mencakup tiga bagian utama:

**a. Tabel `silver.records`**

Menyimpan seluruh record yang berhasil diterima beserta hubungan lineage
terhadap data pada Bronze.

**b. Tabel typed**

Terdapat 19 tabel dengan struktur kolom yang telah disesuaikan
berdasarkan masing-masing sumber data, di antaranya:

-   `silver.orders`
-   `silver.order_items`
-   `silver.payment_events`

Penggunaan tipe data mencakup `timestamptz`, `numeric`, `integer`, dan
`date`. Struktur database juga menerapkan primary key, foreign key,
serta constraint seperti `quantity >= 0` yang ditegakkan langsung oleh
PostgreSQL.

**c. Tabel `silver.rejected_records`**

Digunakan untuk mencatat data yang tidak lolos proses validasi, termasuk
alasan penolakannya.

Beberapa kode rejection yang digunakan:

-   `DUPLICATE`
-   `MISSING_ORDER`
-   `MISSING_PRODUCT`
-   `NEGATIVE_QUANTITY`
-   `REFUND_WITHOUT_CAPTURED_PAYMENT`

**Aturan transformasi dan validasi Silver**

Beberapa ketentuan yang diterapkan selama proses pengolahan meliputi:

1.  Seluruh timestamp diseragamkan ke zona waktu UTC.
2.  Penanganan duplikasi dilakukan secara deterministik. Record dengan
    versi terbaru diprioritaskan, sedangkan hash konten digunakan
    sebagai penentu ketika diperlukan.
3.  Seluruh status dinormalisasi menjadi huruf kapital.
4.  Referensi customer, product, order, dan promotion diperiksa
    validitasnya.
5.  Refund pada order yang tidak memiliki payment captured akan ditolak.

Aturan terakhir memastikan order yang dibatalkan tidak menghasilkan
revenue negatif akibat refund yang tidak memiliki pembayaran sah.

### 5.3 Gold Layer

Gold merupakan lapisan akhir yang menyediakan data siap analisis.

Pembentukan tabel pada layer ini menggunakan hasil Silver sebagai sumber
data, sementara kontrak struktur `gold.sql` dari starter tetap
dipertahankan dan tidak diubah.

Terdapat lima tabel utama dengan tingkat granularitas berbeda:

  -----------------------------------------------------------------------
  Tabel Gold                          Tingkat Granularitas
  ----------------------------------- -----------------------------------
  `gold.order_360`                    Satu record untuk setiap order

  `gold.customer_daily`               Satu customer pada setiap tanggal

  `gold.product_daily`                Satu product pada setiap tanggal

  `gold.channel_campaign_daily`       Kombinasi tanggal, channel, dan
                                      campaign

  `gold.executive_kpis_daily`         Satu record untuk setiap tanggal
                                      bisnis
  -----------------------------------------------------------------------

Dalam proses agregasi, nilai pada tingkat order seperti promo, ongkir,
dan refund didistribusikan ke masing-masing baris item secara
proporsional.

Metode pembulatan yang digunakan tetap menjaga kesesuaian total nilai
hasil alokasi dengan nilai awal. Pendekatan ini juga menghindari
terjadinya *fact multiplication* ketika data digabungkan.

## 6. Validasi Kualitas dan Reconciliation

Untuk memastikan hasil transformasi memenuhi persyaratan, pipeline
menerapkan dua mekanisme pemeriksaan, yaitu quality gate dan
reconciliation.

### Quality Gate

Quality gate ditempatkan setelah Silver selesai diproses dan sebelum
Gold dibangun.

Terdapat 17 pemeriksaan kualitas yang digunakan untuk memastikan
konsistensi data. Beberapa pemeriksaan tersebut mencakup:

-   Keunikan business key.
-   Validitas referensi order, product, dan customer.
-   Pemeriksaan kuantitas agar tidak bernilai negatif.
-   Kesesuaian total payment captured dengan nilai order.
-   Validasi refund agar tidak melebihi payment captured.
-   Kelengkapan record antara Bronze dan Silver.
-   Kesesuaian jumlah baris serta total nilai antara tabel typed dan
    `silver.records`.

Dari seluruh pemeriksaan tersebut, terdapat satu kondisi yang
dikategorikan sebagai warning, yaitu order berstatus `CANCELLED` yang
masih memiliki payment captured.

Warning tersebut tidak menyebabkan pipeline terhenti.

Sebaliknya, apabila pemeriksaan yang bersifat blocking gagal, proses
pembentukan Gold tidak akan dilanjutkan.

### Reconciliation

Setelah seluruh tabel Gold berhasil dibentuk, dilakukan lebih dari 20
pemeriksaan pembandingan terhadap hasil perhitungan independen yang
berasal dari Silver.

Pemeriksaan mencakup berbagai indikator, antara lain:

-   Jumlah order.
-   Total unit.
-   Diskon.
-   Payment.
-   Refund.
-   Net revenue.
-   Spend.
-   Inventory.
-   Support contact.
-   Unit refund.

Seluruh hasil pemeriksaan dicatat pada `ops.quality_checks` sehingga
hasil validasi dapat ditelusuri kembali.

## 7. Definisi dan Asumsi Perhitungan Metrik

Beberapa indikator bisnis belum memiliki definisi yang dijelaskan secara
spesifik dalam README tugas.

Untuk menghindari interpretasi yang tidak konsisten, implementasi
menggunakan sejumlah asumsi kerja yang didokumentasikan pada docstring
di `pipelines/gold/build_gold.py`.

Definisi yang digunakan adalah sebagai berikut:

  -----------------------------------------------------------------------
  Metrik                              Definisi Implementasi
  ----------------------------------- -----------------------------------
  `resolved order`                    Order dengan status selain `PLACED`
                                      dan `PENDING`. Digunakan sebagai
                                      penyebut `return_rate`.

  `refund_rate`                       Jumlah order dengan refund selesai
                                      dibandingkan dengan jumlah order
                                      yang memiliki payment captured.

  `support_contact_rate`              Jumlah tiket support yang dibuat
                                      pada hari tersebut dibandingkan
                                      dengan jumlah order pada hari yang
                                      sama. Nilainya dapat melebihi satu
                                      tiket per order.

  `active_customers`                  Jumlah customer unik yang memiliki
                                      minimal satu order pada hari
                                      tersebut.

  `data_freshness_utc`                Timestamp event bisnis terbaru yang
                                      tersedia di Silver.

  `refunded_units`                    Jumlah unit refund diturunkan dari
                                      nominal refund secara proporsional
                                      karena sumber data refund hanya
                                      menyediakan nilai nominal.
                                      Distribusinya menggunakan metode
                                      largest-remainder ke baris order.
  -----------------------------------------------------------------------

Definisi tersebut merupakan asumsi implementasi untuk melengkapi
kebutuhan metrik yang belum ditentukan secara eksplisit dalam dokumen
tugas.

## 8. Ringkasan Hasil Pemrosesan Dataset

Berdasarkan dataset yang disediakan, pipeline menghasilkan data dengan
rincian sebagai berikut:

  -----------------------------------------------------------------------
  Layer                               Hasil Pemrosesan
  ----------------------------------- -----------------------------------
  Bronze                              158.770 record berhasil dimuat

  Silver                              156.251 record diterima

  Silver Rejected                     2.519 record ditolak, termasuk
                                      1.988 record duplikat

  Gold --- Order                      10.000 order

  Gold --- Customer                   11.334 customer-day

  Gold --- Product                    7.200 product-day

  Gold --- Campaign                   2.602 baris

  Gold --- Executive KPI              90 hari data KPI
  -----------------------------------------------------------------------

Hasil tersebut menunjukkan jumlah record yang diproses pada setiap
lapisan hingga menghasilkan lima tabel analitik Gold.

## 9. Informasi Tambahan dan Batasan Implementasi

Beberapa hal berikut perlu diperhatikan ketika menjalankan atau
melakukan demonstrasi proyek:

1.  **Neon Database**

    Neon hanya digunakan untuk menyimpan sebagian sample data Gold yang
    dibutuhkan untuk demonstrasi. Data Bronze dan Silver tidak pernah
    diunggah ke Neon.

2.  **Konfigurasi NL-to-SQL**

    Pada konfigurasi bawaan `docker-compose.yml`, engine menggunakan:

    ``` yaml
    NL2SQL_PROVIDER: mock
    ```

    Artinya, konfigurasi default masih menggunakan provider mock. Jika
    ingin menggunakan LLM sungguhan, penyesuaian konfigurasi perlu
    mengikuti panduan yang tersedia pada `engine/README.md`.

3.  **Keamanan konfigurasi**

    Jangan memasukkan file `.env`, API key, maupun password database ke
    dalam repository publik atau mengunggahnya ke GitHub.

------------------------------------------------------------------------

**Catatan akhir:** Implementasi ini mengintegrasikan proses pemuatan
data, transformasi bertingkat, validasi kualitas, dan penyediaan dataset
analitik dalam satu alur pipeline yang terorkestrasi oleh Airflow. Hasil
akhirnya dapat digunakan sebagai sumber data untuk kebutuhan analisis
melalui NL-to-SQL engine dan UI.
