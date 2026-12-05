# KING STUDIO DATA PLATFORM
### End-to-End Multi-Cloud Marketing & User Behavior Analytics Pipeline

Nền tảng dữ liệu tập trung chuẩn hóa luồng thu hút người dùng (User Acquisition) và hành vi trong game (Product Analytics) cho hệ sinh thái 10 tựa game tại **King Studio**.

---

## Mục lục
1. [Bối cảnh & Bài toán nghiệp vụ](#1-bối-cảnh--bài-toán-nghiệp-vụ)
2. [Kiến trúc hệ thống Multi-Cloud](#2-kiến-trúc-hệ-thống-multi-cloud)
3. [Mô hình dữ liệu Medallion & Data Marts](#3-mô-hình-dữ-liệu-medallion--data-marts)
4. [Hệ thống BI Dashboard & Giám sát vận hành](#4-hệ-thống-bi-dashboard--giám-sát-vận-hành)
5. [Công nghệ sử dụng (Tech Stack)](#5-công-nghệ-sử-dụng-tech-stack)
6. [Cấu trúc dự án (Repository Structure)](#6-cấu-trúc-dự-án-repository-structure)
7. [Hướng dẫn cài đặt (Setup & Configuration)](#7-hướng-dẫn-cài-đặt-setup--configuration)
8. [Hướng dẫn cách chạy hệ thống (How to Run)](#8-hướng-dẫn-cách-chạy-hệ-thống-how-to-run)
9. [Vận hành tự động (CI/CD, Cron Schedule & FinOps)](#9-vận-hành-tự-động-cicd-cron-schedule--finops)
10. [Kiểm soát chất lượng & Xử lý sự cố](#10-kiểm-soát-chất-lượng--xử-lý-sự-cố)

---

## 1. Bối cảnh & Bài toán nghiệp vụ

**King Studio** vận hành danh mục **10 tựa game mobile** (*Candy Crush Saga, Soda Saga, Pet Rescue Saga, Farm Heroes Saga, Blossom Blast Saga, Bubble Witch 3 Saga, Diamond Diaries Saga, Jelly Saga, Solitaire, Friends Saga*) phủ sóng tại **14 quốc gia**. Trước khi xây dựng nền tảng này, dữ liệu doanh nghiệp gặp 2 điểm nghẽn lớn:

* **Phân mảnh dữ liệu Marketing (User Acquisition):** Đội ngũ UA chạy chiến dịch hằng ngày trên **Meta Ads, TikTok Ads và Google Ads**. Việc tổng hợp chi phí, lượt cài đặt (`Installs`), `CPI` và `ROAS` phải thao tác thủ công rời rạc trên từng Ads Manager.
* **Dữ liệu hành vi phức tạp (Product Analytics):** Sự kiện người chơi từ **Firebase / GA4** (`first_open`, `session_start`, `level_start`, `level_end`, `in_app_purchase`, `ad_impression`...) nằm dưới dạng cấu trúc lồng nhau (`nested JSON/Parquet`), gây khó khăn khi truy vấn phân tích trực tiếp.

### Mục tiêu & Vai trò (Data Engineer — Data Platform Team)
Xây dựng hệ thống **ETL/ELT tự động hóa hoàn toàn** theo kiến trúc **Multi-Cloud Medallion**:
1. Thu thập dữ liệu tự động qua API (**FastAPI**) và kho lưu trữ **AWS S3**.
2. Điều phối xử lý bằng **Apache Airflow**, chuẩn hóa dữ liệu qua 3 tầng (**Bronze -> Silver -> Gold**) trên **AWS Redshift** sẵn sàng trước **08:30 AM** mỗi ngày.
3. Cung cấp lớp báo cáo tự phục vụ (Self-Service BI) qua **Apache Superset** và giám sát sức khỏe hạ tầng thời gian thực qua **Prometheus & Grafana**.

---

## 2. Kiến trúc hệ thống Multi-Cloud

![Medallion Architecture](images/medallion-architecture.png)

### Phân tách hạ tầng Compute & Storage
Hệ thống tối ưu chi phí và hiệu năng bằng cách tách biệt các node tính toán trên **Azure** với lớp lưu trữ/phân tích trên **AWS**:

| Thành phần hạ tầng | Nền tảng Cloud | Vai trò & Dịch vụ vận hành |
| :--- | :--- | :--- |
| **Compute Node 1 (`jde-project`)** | **Microsoft Azure VM** | Vận hành **Apache Airflow** (Celery Executor, Redis, PostgreSQL) và **FastAPI** để trích xuất dữ liệu từ Meta/TikTok/Google Ads & GA4. |
| **Data Lake (`Raw & Staging`)** | **AWS S3** | Lưu trữ dữ liệu thô định dạng JSON/Parquet và kết nối trực tiếp với **Redshift Spectrum** để truy vấn ngoại vi tốc độ cao. |
| **Data Warehouse (`Medallion DW`)** | **AWS Redshift** | Thực thi các tác vụ biến đổi SQL (`Bronze` -> `Silver` -> `Gold`), phục vụ truy vấn phân tích cho toàn công ty. |
| **Compute Node 2 (`monitor-project`)** | **Microsoft Azure VM** | Vận hành **Apache Superset** (cổng `8088`) trực quan hóa dữ liệu kinh doanh, kết hợp **Prometheus** (`9090`) & **Grafana** (`3000`) giám sát hệ thống. |
| **CI/CD & FinOps Automation** | **GitHub Actions** | Tự động deploy code lên máy chủ khi push lên `main` và tự động bật/tắt 2 VM Azure theo khung giờ làm việc. |

---

## 3. Mô hình dữ liệu Medallion & Data Marts

Dữ liệu trên **AWS Redshift** được chuẩn hóa qua 3 tầng, đảm bảo tính toàn vẹn, chống trùng lặp (`Idempotent` thông qua cơ chế `Staging + MERGE / DELETE-INSERT`) và hoàn tất trước **08:30 sáng** hằng ngày:

| Tầng dữ liệu | Schema / Bảng chính | Đặc tả kỹ thuật & Nghiệp vụ |
| :--- | :--- | :--- |
| **Bronze (Raw)** | `bronze.meta_ads`<br>`bronze.tiktok_ads`<br>`bronze.google_ads`<br>`bronze.ga4_events` | Lưu trữ dữ liệu nguyên bản từ API quảng cáo (JSON) và dữ liệu sự kiện GA4 từ AWS S3 (qua Redshift Spectrum / `COPY`) đã được làm phẳng (`flatten`), ép kiểu chuẩn xác từ chuỗi thô. |
| **Silver (Clean)** | `silver.ads_unified`<br>`silver.fact_campaign`<br>`silver.fact_adset`<br>`silver.fact_ad`<br>`silver.events_*` | • **Marketing:** Hợp nhất 3 kênh Ads về bảng chuẩn `ads_unified`, quy đổi đồng nhất tỷ giá về **USD**, khử trùng lặp (`deduplication`) và phân tách 3 cấp độ chi tiết (`Campaign`, `AdSet`, `Ad`).<br>• **Behavior:** Tách bạch các bảng sự kiện sạch (`first_open`, `level_end`, `in_app_purchase`, `ad_impression`...). |
| **Gold (Data Mart)** | `gold.ua_roas_daily`<br>`gold.user_daily`<br>`gold.cost_monitoring` | • **`ua_roas_daily`:** Tổng hợp `Spend`, `Installs`, `CPI`, `ROAS` theo ngày, game, nền tảng, quốc gia và chiến dịch.<br>• **`user_daily`:** Chỉ số hành vi cốt lõi (`DAU`, `New Users`, `Sessions`, `Engaged Sessions`, `Levels Won`, `Win Rate`, `IAP/Ad Revenue`, `ARPDAU`).<br>• **`cost_monitoring`:** Theo dõi ngân sách quảng cáo và đối soát sai lệch số liệu với Ads Manager. |

---

## 4. Hệ thống BI Dashboard & Giám sát vận hành

### Apache Superset Dashboards (Cổng `8088`)
* **Page 1 — Executive & UA Performance:** Theo dõi tổng quan chi phí marketing, lượt cài đặt, xu hướng `CPI` và hiệu quả hoàn vốn `ROAS` trên 10 tựa game và 14 quốc gia.
* **Page 2 — User Behavior & Monetization (`gold.user_daily`):**
  * **KPI Scorecards:** `Total DAU`, `Total Revenue (USD)`, `ARPDAU`, `Overall Win Rate (%)`.
  * **Engagement Analytics:** Biểu đồ kết hợp (Mixed Chart) phân tích tương quan giữa `DAU` và tổng thời gian trải nghiệm (`Engagement Minutes`).
  * **Player Journey Funnel:** Phễu chuyển đổi hành vi 4 bước: `Sessions` -> `Engaged Sessions` -> `Levels Started` -> `Levels Won`.
  * **Monetization Breakdown:** So sánh cơ cấu doanh thu giữa **In-App Purchase (IAP)** và **In-Game Ads**, kèm bảng phân tích hiệu suất theo `country_code` và `platform`.

### Observability & Infrastructure Monitoring (Prometheus + Grafana)
* **Prometheus (`:9090`):** Thu thập metrics hệ thống (`node_exporter`, `cadvisor`) từ các container Docker.
* **Grafana (`:3000`):** Hiển thị dashboard theo dõi CPU, RAM, Disk I/O và cảnh báo tự động khi container Airflow/Superset gặp sự cố hoặc quá tải bộ nhớ.

---

## 5. Công nghệ sử dụng (Tech Stack)

| Phân lớp | Công nghệ & Công cụ |
| :--- | :--- |
| **Data Sources & Ingestion API** | Meta Ads API, TikTok Ads API, Google Ads API, Firebase / GA4 Export, **FastAPI** |
| **Orchestration** | **Apache Airflow** (Celery Executor, Redis, PostgreSQL) |
| **Data Lake & Data Warehouse** | **AWS S3** (Parquet, Spectrum), **AWS Redshift** |
| **BI & Visualization** | **Apache Superset** |
| **Monitoring & Alerting** | **Prometheus**, **Grafana** |
| **Cloud & Containerization** | **Microsoft Azure Virtual Machines** (`jde-project`, `monitor-project`), **Docker**, **Docker Compose** |
| **Languages & CI/CD** | **Python** (`pandas`, `boto3`, `psycopg2`, `requests`, `fastapi`), **SQL**, **GitHub Actions** |

---

## 6. Cấu trúc dự án (Repository Structure)

```text
KING-STUDIO-PROJECT/
├── .github/
│   └── workflows/
│       ├── cd.yml                  # CI/CD tự động deploy mã nguồn lên Azure VM
│       ├── vm-schedule.yml         # Lịch bật/tắt tự động VM1 (Airflow Node)
│       └── start-vm2.yml           # Lịch bật/tắt tự động VM2 (Superset & Grafana Node)
├── config/                         # Cấu hình kết nối AWS, Redshift & biến môi trường
├── dags/
│   ├── marketing/                  # Module trích xuất & chuẩn hóa Ads (Meta, TikTok, Google)
│   │   ├── extract_meta.py
│   │   ├── extract_gg.py
│   │   ├── extract_tiktok.py
│   │   ├── transform.py
│   │   └── Load.py
│   ├── sql/                        # Các script SQL biến đổi Bronze -> Silver -> Gold
│   ├── etl_marketing.py            # DAG điều phối luồng dữ liệu Marketing
│   ├── etl_behavior.py             # DAG điều phối luồng dữ liệu hành vi GA4
│   └── etl_gold_mart.py            # DAG tổng hợp các bảng Data Mart tầng Gold
├── data/                           # Dữ liệu mẫu / staging cục bộ (ga4, raw, transform)
├── images/
│   └── medallion-architecture.png  # Sơ đồ kiến trúc dữ liệu Medallion
├── logs/                           # Nhật ký thực thi của các Airflow tasks
├── plugins/                        # Custom operators & hooks cho Airflow
├── superset/                       # Cấu hình triển khai Apache Superset trên Docker
├── docker-compose.yaml             # Khởi chạy toàn bộ stack dịch vụ
├── pipeline.log                    # Nhật ký vận hành hệ thống 7 ngày
└── README.md                       # Tài liệu kỹ thuật & hướng dẫn vận hành dự án
```

---

## 7. Hướng dẫn cài đặt (Setup & Configuration)

### Bước 1: Clone mã nguồn và chuẩn bị môi trường Python
Yêu cầu máy chủ (Ubuntu 22.04+ trên Azure VM hoặc máy local) đã cài sẵn **Docker**, **Docker Compose v2**, và **Python 3.11+**:

```bash
git clone [https://github.com/Danny-AI28/KING-STUDIO-PROJECT.git](https://github.com/Danny-AI28/KING-STUDIO-PROJECT.git)
cd KING-STUDIO-PROJECT

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Bước 2: Cấu hình file biến môi trường (`.env`)
Tạo file `.env` tại thư mục gốc của dự án để khai báo thông số kết nối AWS S3, AWS Redshift, Airflow và Superset:

```env
# --- AWS S3 & IAM ---
AWS_ACCESS_KEY_ID=your_aws_access_key
AWS_SECRET_ACCESS_KEY=your_aws_secret_key
AWS_DEFAULT_REGION=ap-southeast-1
S3_BUCKET_NAME=king-studio-datalake

# --- AWS Redshift ---
REDSHIFT_HOST=your-cluster.redshift.amazonaws.com
REDSHIFT_PORT=5439
REDSHIFT_DB=king_studio_dw
REDSHIFT_USER=admin
REDSHIFT_PASSWORD=your_redshift_password
REDSHIFT_IAM_ROLE=arn:aws:iam::123456789012:role/RedshiftS3SpectrumRole

# --- Apache Airflow ---
AIRFLOW_UID=50000
_AIRFLOW_WWW_USER_USERNAME=admin
_AIRFLOW_WWW_USER_PASSWORD=admin

# --- Apache Superset ---
SUPERSET_SECRET_KEY=your_super_secret_random_key_here
SUPERSET_LOAD_EXAMPLES=no
SUPERSET_PORT=8088
```

---

## 8. Hướng dẫn cách chạy hệ thống (How to Run)

### Cách 1: Khởi chạy trên máy Local / Server qua Docker Compose
1. **Khởi tạo database và tài khoản mặc định cho Airflow (chỉ chạy lần đầu tiên):**
   ```bash
   docker compose up airflow-init
   ```
2. **Khởi động toàn bộ dịch vụ ở chế độ chạy nền:**
   ```bash
   docker compose up -d
   ```
3. **Kiểm tra trạng thái toàn bộ container:**
   ```bash
   docker compose ps
   ```
   *(Đảm bảo tất cả các container Airflow, FastAPI, Superset, Prometheus, Grafana đều hiển thị trạng thái `Up` hoặc `Up (healthy)`).*

### Cách 2: Khởi chạy trên hạ tầng Cloud thực tế (Azure VM + AWS)
1. **Bật 2 máy ảo Azure:**
   * Chờ lịch tự động kích hoạt qua GitHub Actions, hoặc vào tab **Actions** trên GitHub -> chọn workflow -> bấm **Run workflow** -> chọn `action: start` cho cả **`jde-project`** (VM1) và **`monitor-project`** (VM2).
2. **Kết nối SSH vào từng VM để kiểm tra dịch vụ (nếu cần):**
   ```bash
   # Truy cập VM1 (Airflow & FastAPI)
   ssh azureuser@<IP_VM1>
   cd ~/KING-STUDIO-PROJECT && docker compose ps

   # Truy cập VM2 (Superset, Prometheus & Grafana)
   ssh azureuser@<IP_VM2>
   cd ~/KING-STUDIO-PROJECT && docker compose ps
   ```

### Cách 3: Chạy các luồng xử lý dữ liệu (ETL Pipelines) trên Apache Airflow
1. Mở trình duyệt truy cập **Airflow Web UI** tại địa chỉ `http://<IP_VM1>:8080` (hoặc `http://localhost:8080` nếu chạy local) và đăng nhập (`admin` / `admin`).
2. Vào **Admin -> Connections** và cấu hình 2 kết nối:
   * `aws_default`: Loại `Amazon Web Services` (nhập Access Key & Secret Key của AWS S3).
   * `redshift_default`: Loại `Amazon Redshift` (nhập Host, Port `5439`, Database, User và Password).
3. Tại màn hình **DAGs**, bật nút gạt (**Unpause**) và bấm nút **Trigger DAG (biểu tượng Play)** theo đúng thứ tự phụ thuộc dữ liệu:
   * **Bước 1:** Chạy `etl_marketing` (trích xuất Meta/TikTok/Google Ads -> tải lên S3 -> nạp vào Redshift `bronze` & `silver`).
   * **Bước 2:** Chạy `etl_behavior` (đọc dữ liệu sự kiện GA4 từ S3 -> làm phẳng & chuẩn hóa vào Redshift `bronze` & `silver`).
   * **Bước 3:** Chạy `etl_gold_mart` (tổng hợp dữ liệu từ tầng `silver` thành các bảng phân tích `gold.ua_roas_daily`, `gold.user_daily`, `gold.cost_monitoring`).

### Cách 4: Kiểm tra API, Xem Dashboard Superset & Giám sát Grafana
1. **Kiểm tra FastAPI Data Service (`http://<IP_VM1>:8000/docs`):**
   * Mở giao diện Swagger UI, chọn endpoint dữ liệu Ads/Telemetry -> bấm **Try it out -> Execute** để kiểm tra dữ liệu trả về.
2. **Xem báo cáo trên Apache Superset (`http://<IP_VM2>:8088`):**
   * Đăng nhập Superset -> vào **Settings -> Database Connections -> + Database** -> chọn **Amazon Redshift** và nhập chuỗi kết nối SQLAlchemy:
     `redshift+psycopg2://<REDSHIFT_USER>:<REDSHIFT_PASSWORD>@<REDSHIFT_HOST>:5439/king_studio_dw`
   * Vào mục **Dashboards** -> mở **King Studio Executive & User Behavior Dashboard** để xem các biểu đồ tương tác và lọc theo ngày (`event_date`), quốc gia (`country_code`), nền tảng (`platform`).
3. **Theo dõi sức khỏe hệ thống trên Grafana (`http://<IP_VM2>:3000`):**
   * Đăng nhập Grafana (`admin` / `admin`) -> thêm Data Source **Prometheus** (`http://prometheus:9090`) -> mở dashboard giám sát CPU, RAM, Disk và trạng thái container theo thời gian thực.

### Cách 5: Dừng hệ thống khi không sử dụng
* **Trên máy Local:**
  ```bash
  docker compose down
  ```
* **Trên Azure Cloud:**
  * Chạy workflow dừng máy (`action: stop`) trên GitHub Actions hoặc để hệ thống **Azure Auto-shutdown** tự động tắt máy đúng giờ để ngừng tính phí.

---

## 9. Vận hành tự động (CI/CD, Cron Schedule & FinOps)

### 1. Cấu hình GitHub Secrets
Khai báo các biến bảo mật trong **Settings -> Secrets and variables -> Actions** trên repository GitHub:
* `AZURE_CREDENTIALS`: Chuỗi JSON của Azure Service Principal có quyền `Contributor` trên Resource Group `jdeproject_group`.
* `VM1_HOST`, `VM2_HOST`, `VM_USER`, `VM_SSH_KEY`: Thông tin SSH để workflow `cd.yml` tự động `git pull` và khởi động lại container mỗi khi push code mới lên nhánh `main`.

### 2. Lịch bật/tắt máy ảo tối ưu chi phí (FinOps Scheduling)

| Máy ảo (VM) | Vai trò | Workflow quản lý | Lịch bật (Giờ VN) | Lịch tắt (Giờ VN) |
| :--- | :--- | :--- | :--- | :--- |
| **`jde-project`** | Airflow ETL & FastAPI | `.github/workflows/vm-schedule.yml` | 05:30 AM (`22:30 UTC`) | 11:00 AM (`04:00 UTC`) |
| **`monitor-project`** | Superset & Grafana | `.github/workflows/start-vm2.yml` | 07:00 AM (`00:00 UTC`) | 11:00 PM (`16:00 UTC`) |

---

## 10. Kiểm soát chất lượng & Xử lý sự cố

* **Cơ chế Idempotent & Kiểm tra dữ liệu:** Mọi pipeline đều chạy theo cơ chế xóa phân vùng ngày đang xử lý (`DELETE WHERE event_date = '{{ ds }}'`) trước khi nạp mới từ bảng Staging, đảm bảo chạy lại nhiều lần (backfill/retry) không bao giờ gây nhân đôi dữ liệu. Kết quả đối soát và lỗi (nếu có) được ghi tự động vào `pipeline.log`.
* **Lỗi ép kiểu số thập phân trên Redshift (`Invalid digit, Value ','`):** Dữ liệu doanh thu/chi phí từ nguồn ngoài đôi khi dùng dấu phẩy `,` ngăn cách thập phân; toàn bộ script SQL tầng Silver đã áp dụng `REPLACE(col, ',', '.')::FLOAT8` trước khi tính toán.
* **Lỗi sắp xếp Funnel Chart trên Apache Superset:** Do một người chơi thực hiện nhiều `Levels Started` trong một `Session`, widget Funnel mặc định của ECharts tự đẩy bước có giá trị lớn nhất lên đỉnh phễu. Khắc phục bằng cách sử dụng **Horizontal Bar Chart** sắp xếp tăng dần theo `step_name` (`1.` -> `4.`) để giữ đúng thứ tự hành trình người chơi.
* **Độ trễ Cron trên GitHub Actions:** GitHub Actions Free có thể trễ 10–30 phút ở các khung giờ tròn (`:00 UTC`). Hệ thống được khuyến nghị dùng phút lẻ (ví dụ `:17`) và bật kèm tính năng **Auto-shutdown** trực tiếp trên Azure Portal để đảm bảo máy luôn tắt đúng giờ.