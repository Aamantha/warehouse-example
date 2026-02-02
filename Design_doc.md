


# fact_ecommerce_sales

<img src="image.png" alt="alt text" width="3000"/>

# rt treaming 
<img src='image-1.png' width='3000'>

![alt text](image-2.png)


Apache Airflow DAGs

* Orchestrate and schedule Apache Beam jobs
* Manage workflow dependencies and task execution
* Provide monitoring, logging, and retry mechanisms
* Handle both streaming and batch pipeline triggers

Data Processing Modes

* Real-time (Streaming): Continuous data ingestion and processing
* Batch: Scheduled periodic data processing (hourly, daily, etc.)

Apache Beam Pipelines

* Unified programming model for batch and streaming
* Define data transformations and processing logic


Google Cloud Dataflow

* Managed execution engine for Beam pipelines
* Auto-provisions compute resources
* Handles auto-scaling based on workload
* Manages distributed cluster operations


Google BigQuery

* Centralized data warehouse
* Stores processed data from all pipelines



# tradeoffs 
1. Learning Curve

* Team needs to understand both batch and streaming concepts ,Debugging distributed pipelines can be complex

2. Cloud Vendor Lock-in

* Solution is tightly coupled to Google Cloud Platform (GCP)
* Migration to other cloud providers (AWS, Azure) requires significant rework
* Beam pipelines would need different runners for other clouds

3. High Cloud Dependency

* Heavy reliance on GCP services (Dataflow, BigQuery, etc.)
* Limited ability to run workloads on-premises

4. Cost 

* Vendor pricing changes directly impact operational costs
* Service availability dependent on GCP uptime
* Managed services can be more expensive than self-hosted alternatives
* Auto-scaling may lead to unexpected cost spikes
* Less granular control over resource spending

5. Limited Cluster Control

* Less flexibility in cluster provisioning compared to self-managed solutions.

