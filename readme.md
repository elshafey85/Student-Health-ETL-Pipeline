# Student Health ETL Pipeline

This project implements a Big Data pipeline using the Medallion Architecture.

## System Architecture

```mermaid
graph LR
    %% Data Flow Connections
    SIM -->|Writes| LZ
    BRONZE -.->|Trigger| SPARK
    SPARK -->|Process| B_DATA
    GOLD -.->|Trigger| SPARK
    SPARK -->|Model| G_DATA
    LOAD -->|JDBC Push| SNOW

    subgraph Orchestration ["Orchestration (Airflow)"]
        DAG[health_etl_dag.py] --> SIM[simulation_phase]
        DAG --> BRONZE[bronze_phase]
        DAG --> GOLD[gold_phase]
        DAG --> LOAD[load_phase]
    end

    subgraph Storage ["Hadoop HDFS Storage"]
        LZ[/Landing Zone CSV/]
        B_DATA[(Bronze Layer JSON)]
        G_DATA[(Gold Layer Parquet)]
    end

    subgraph Computing ["Processing (Spark on YARN)"]
        SPARK(Spark Processing Engine)
    end

    subgraph Cloud ["Analytics (Snowflake)"]
        SNOW[(Snowflake Tables)]
    end

    %% Color Definitions
    classDef airflow fill:#e1f5fe,stroke:#01579b,stroke-width:2px,color:#01579b;
    classDef hdfs fill:#fff3e0,stroke:#e65100,stroke-width:2px,color:#e65100;
    classDef spark fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px,color:#7b1fa2;
    classDef snowflake fill:#e0f2f1,stroke:#00695c,stroke-width:2px,color:#00695c;

    %% Applying Colors
    class DAG,SIM,BRONZE,GOLD,LOAD airflow;
    class LZ,B_DATA,G_DATA hdfs;
    class SPARK spark;
    class SNOW snowflake;
