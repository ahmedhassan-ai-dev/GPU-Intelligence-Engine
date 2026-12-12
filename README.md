# 🚀 GPU Intelligence Engine: Large-Scale AI Cluster Efficiency & Telemetry Analytics

[![Python](https://img.shields.io/badge/Python-3.12-blue.svg)](https://www.python.org/)
[![PySpark](https://img.shields.io/badge/Apache%20Spark-4.0.1-orange.svg)](https://spark.apache.org/)
[![Storage](https://img.shields.io/badge/Format-Apache%20Parquet-green.svg)](https://parquet.apache.org/)
[![Dataset](https://img.shields.io/badge/Dataset-Alibaba%20PAI%202020-red.svg)](https://github.com/alibaba/clusterdata)

An end-to-end **Big Data Engineering & Analytics Pipeline** built with **PySpark** and **Spark SQL** to evaluate GPU cluster resource efficiency, detect hardware underutilization, diagnose compute/memory/I/O bottlenecks, and quantify workload waste across **3+ million AI task telemetry records** from the **Alibaba GPU Cluster Trace 2020** (~1.23 GB).

---

## 🏗️ System Architecture & Data Pipeline

```text
+-------------------------------------------------------------------------+
|                   1. RAW TELEMETRY INGESTION (~1.23 GB)                 |
|  pai_machine_spec | pai_task_table | pai_group_tag | pai_sensor_table   |
+------------------------------------+------------------------------------+
                                     |
                                     v
+-------------------------------------------------------------------------+
|               2. DATA CLEANING & PARQUET CONVERSION (PySpark)           |
|  Schema Enforcement | Null/Outlier Filtering | 1.98x Compression (509MB)|
+------------------------------------+------------------------------------+
                                     |
                                     v
+-------------------------------------------------------------------------+
|                3. STAR-SCHEMA INTEGRATION & FEATURE ENGINEERING         |
|  BroadcastHashJoin | 3,027,395 Master Rows | 49 Engineered KPI Columns  |
+------------------------------------+------------------------------------+
                                     |
                                     v
+-------------------------------------------------------------------------+
|          4. DISTRIBUTED ANALYTICS (Spark SQL & Window Functions)        |
|  Hardware Waste | AI Workload Profiling | User Ranking | Bottlenecks    |
+------------------------------------+------------------------------------+
                                     |
                                     v
+-------------------------------------------------------------------------+
|             5. BENCHMARKING & VISUAL REPORTING (300 DPI PNGs)           |
|  AQE + Caching (3.94s) | 8 High-Resolution Analytical Figures           |
+-------------------------------------------------------------------------+
```

---

## 📊 Key Analytical Findings

1. **Severe Cluster-Wide GPU Over-Provisioning (75.9% Waste Rate):**
   - **41.5%** of GPU task records (`1,256,321` instances) operate in the **Severely Underutilized (<25%)** tier with an average allocation efficiency of just **8.26%**.
   - **34.4%** (`1,041,750` instances) are **Zombie GPU Tasks (0% Utilization)**—reserving physical GPU cards while performing zero GPU computation.
   - Only **9.1%** (`277,386` instances) achieve **High Efficiency ($\ge 60\%$)**.

2. **Hardware-Specific Resource Waste:**
   - **NVIDIA V100** nodes exhibit extreme over-requesting: users request an average of **1.386 GPUs** per task while consuming only **0.22 GPUs** (**14.71%** efficiency).
   - **MISC** accelerator nodes account for the highest cumulative waste (**778,159.4 wasted GPU cards**) with a **38.06%** zombie task rate.
   - **NVIDIA T4** nodes achieve the highest average allocation efficiency (**28.58%**).

3. **AI Workload Efficiency vs. Failure Rates:**
   - **XLNet** (**65.56%**), **NMT** (**40.19%**), and **BERT** (**39.80%**) demonstrate the strongest GPU compute efficiency.
   - **GraphLearn** suffers from severe bottlenecks (**1.43%** GPU efficiency) paired with the highest task failure rate (**29.28%**).

4. **Impact of Failed Tasks & Top Resource Wasters:**
   - **Failed** tasks waste **343,014.1 GPU cards**, with **71.92%** remaining completely idle (**0% GPU utilization**) before crashing.
   - Using Spark SQL Window Functions (`DENSE_RANK()`), the **top 5 users** alone account for over **367,500 wasted GPU cards**, with some high-volume users averaging **3.02%** efficiency.

---

## ⚡ PySpark Performance Optimization Benchmarks

| Optimization Stage | Storage / Configuration | Footprint / Time | Improvement |
| :--- | :--- | :--- | :--- |
| **Raw CSV Baseline** | Uncompressed CSV (`pai_sensor_table.csv`) | `1007.94 MB` / `21.74s` | Baseline |
| **Columnar Parquet** | Snappy-Compressed Parquet (`sensor_table.parquet`) | `509.04 MB` / `15.86s` | **1.98x smaller**, **27% faster** |
| **Default Shuffle** | `spark.sql.shuffle.partitions=200` (Uncached) | `4.35s` | Default Catalyst Plan |
| **Tuned + Cached + AQE** | `spark.sql.shuffle.partitions=16` + `.cache()` | `3.94s` | **InMemoryTableScan + AQE** |

---

## 📈 Visual Analytics Dashboard

All high-resolution figures (300 DPI) are generated automatically by `07_visualization.ipynb` and stored separately in `reports/figures/`:

1. **`01_gpu_waste_by_hardware.png`** — Shows total wasted GPU cards across physical GPU hardware types (`MISC`, `P100`, `T4`, `V100`, `V100M32`).
2. **`02_gpu_efficiency_vs_zombie_tasks.png`** — Compares average GPU allocation efficiency with the percentage of zero-utilization (zombie) tasks for each hardware type.
3. **`03_workload_gpu_efficiency.png`** — Compares average GPU allocation efficiency across AI workload types (`XLNet`, `NMT`, `BERT`, `CTR`, `ResNet`, `Inception`, `RL`, `GraphLearn`).
4. **`04_workload_failure_rate.png`** — Shows the task failure rate for each AI workload type.
5. **`05_gpu_efficiency_tier_distribution.png`** — Shows the distribution of GPU task instances across the GPU efficiency tiers.
6. **`06_requested_vs_actual_gpus.png`** — Compares requested GPU cards with actual GPU usage across task execution statuses (`Terminated`, `Failed`, `Running`).
7. **`07_top_gpu_wasting_users.png`** — Ranks the top 10 users by wasted GPU cards and displays their average GPU efficiency.
8. **`08_spark_optimization_benchmark.png`** — Compares PySpark execution times across CSV, Parquet, shuffle partition, and caching configurations.

---

## 📁 Repository Structure

```text
GPU-Intelligence-Engine/
├── notebooks/
│   ├── 01_data_exploration.ipynb        # Schema inspection & raw data profiling
│   ├── 02_data_cleaning.ipynb           # Data sanitization & Parquet conversion
│   ├── 03_data_integration.ipynb        # Multi-table Star-Schema joins (BroadcastHashJoin)
│   ├── 04_feature_engineering.ipynb     # Efficiency KPIs, waste metrics & tier classification
│   ├── 05_spark_analytics.ipynb         # Spark SQL queries & Window Function rankings
│   ├── 06_performance_evaluation.ipynb  # CSV vs Parquet benchmarks, caching & explain() plans
│   └── 07_visualization.ipynb           # 300-DPI Matplotlib/Seaborn analytical charts
├── reports/
│   └── figures/
│       ├── 01_gpu_waste_by_hardware.png
│       ├── 02_gpu_efficiency_vs_zombie_tasks.png
│       ├── 03_workload_gpu_efficiency.png
│       ├── 04_workload_failure_rate.png
│       ├── 05_gpu_efficiency_tier_distribution.png
│       ├── 06_requested_vs_actual_gpus.png
│       ├── 07_top_gpu_wasting_users.png
│       └── 08_spark_optimization_benchmark.png
├── data/
│   └── processed/                       # Parquet tables & Spark SQL aggregated outputs
├── README.md
└── requirements.txt
```

---

## 🚀 How to Run

1. **Clone the Repository:**
   ```bash
   git clone https://github.com/ahmedhassan-ai-dev/GPU-Intelligence-Engine.git
   cd GPU-Intelligence-Engine
   ```
2. **Install Dependencies:**
   ```bash
   pip install -r requirements.txt
   ```
3. **Dataset Setup:**
   Download the **Alibaba Cluster Trace 2020 (`pai_*` tables)** into `data/raw/tables/` and execute the notebooks sequentially from `01_data_exploration.ipynb` through `07_visualization.ipynb`.

---

## 🛠️ Actionable Engineering Recommendations

1. **Enable Hardware Partitioning (NVIDIA MIG / MPS):** Partition high-memory GPUs (`V100`, `P100`) for low-utilization workloads (`CTR`, `Inception`, `GraphLearn`) to recover up to **60% of stranded compute capacity**.
2. **Automated Zombie Watchdog:** Implement a scheduler daemon that reclaims GPU allocations from tasks exhibiting **0% GPU utilization for >10 minutes** (eliminating **71.9%** of failed-task waste).
3. **Tier-Based Quota Enforcement:** Restrict multi-GPU `V100` allocations to compute-bound architectures (`XLNet`, `BERT`, `NMT`) and route lightweight jobs to `T4` nodes.