---
tags:
- setfit
- sentence-transformers
- text-classification
- generated_from_setfit_trainer
widget:
- text: 'event_types: Unhealthy, Killing | log_lines: Liveness probe failed: command
    /healthcheck exited with 1, process appears hung, restarting | pod_status_reason:
    CrashLoopBackOff | termination_reason: Error'
- text: 'event_types: FailedCreate | log_lines: Error creating: pods is forbidden:
    exceeded quota, namespace staging ResourceQuota exceeded | pod_status_reason:
    None | termination_reason: None'
- text: 'event_types: Failed, BackOff | log_lines: unauthorized: authentication required,
    failed to authorize: failed to fetch anonymous token | pod_status_reason: ErrImagePull
    | termination_reason: None'
- text: 'event_types: BackOff, Killing | log_lines: python3: MemoryError, Traceback
    killed by signal 9 SIGKILL, worker process exiting due to memory | pod_status_reason:
    OOMKilled | termination_reason: OOMKilled'
- text: 'event_types: Unhealthy, Killing | log_lines: Liveness probe failed: HTTP
    probe failed 500, application deadlocked, killing container | pod_status_reason:
    CrashLoopBackOff | termination_reason: Error'
metrics:
- accuracy
pipeline_tag: text-classification
library_name: setfit
inference: true
base_model: sentence-transformers/all-MiniLM-L6-v2
---

# SetFit with sentence-transformers/all-MiniLM-L6-v2

This is a [SetFit](https://github.com/huggingface/setfit) model that can be used for Text Classification. This SetFit model uses [sentence-transformers/all-MiniLM-L6-v2](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2) as the Sentence Transformer embedding model. A [LogisticRegression](https://scikit-learn.org/stable/modules/generated/sklearn.linear_model.LogisticRegression.html) instance is used for classification.

The model has been trained using an efficient few-shot learning technique that involves:

1. Fine-tuning a [Sentence Transformer](https://www.sbert.net) with contrastive learning.
2. Training a classification head with features from the fine-tuned Sentence Transformer.

## Model Details

### Model Description
- **Model Type:** SetFit
- **Sentence Transformer body:** [sentence-transformers/all-MiniLM-L6-v2](https://huggingface.co/sentence-transformers/all-MiniLM-L6-v2)
- **Classification head:** a [LogisticRegression](https://scikit-learn.org/stable/modules/generated/sklearn.linear_model.LogisticRegression.html) instance
- **Maximum Sequence Length:** 256 tokens
- **Number of Classes:** 8 classes
<!-- - **Training Dataset:** [Unknown](https://huggingface.co/datasets/unknown) -->
<!-- - **Language:** Unknown -->
<!-- - **License:** Unknown -->

### Model Sources

- **Repository:** [SetFit on GitHub](https://github.com/huggingface/setfit)
- **Paper:** [Efficient Few-Shot Learning Without Prompts](https://arxiv.org/abs/2209.11055)
- **Blogpost:** [SetFit: Efficient Few-Shot Learning Without Prompts](https://huggingface.co/blog/setfit)

### Model Labels
| Label | Examples                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
|:------|:--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| 6     | <ul><li>'event_types: Unhealthy | log_lines: Readiness probe failed: timeout: health rpc did not complete within 1s, context deadline exceeded | pod_status_reason: None | termination_reason: None'</li><li>'event_types: Unhealthy | log_lines: Readiness probe failed: tcp connect failed on port 3000, ECONNREFUSED, service not listening | pod_status_reason: None | termination_reason: None'</li><li>'event_types: Unhealthy | log_lines: Readiness probe failed: connection refused, dial tcp 10.244.0.5:8080: connect: connection refused | pod_status_reason: None | termination_reason: None'</li></ul>                                                                                                                                     |
| 5     | <ul><li>'event_types: Killing, OOMKilling, Unhealthy | log_lines: runtime: out of memory, fatal error: runtime: out of memory, goroutine 1 [running], signal: killed | pod_status_reason: OOMKilled | termination_reason: OOMKilled'</li><li>'event_types: BackOff, Killing | log_lines: container memory usage exceeds limit, memory limit reached for container server, process killed due to memory pressure | pod_status_reason: OOMKilled | termination_reason: OOMKilled'</li><li>'event_types: Killing, Unhealthy | log_lines: FATAL ERROR: CALL_AND_RETRY_LAST Allocation failed - JavaScript heap out of memory, Killed process 1 | pod_status_reason: OOMKilled | termination_reason: OOMKilled'</li></ul>                                    |
| 0     | <ul><li>'event_types: BackOff, Started, Pulled | log_lines: Error loading shared library, symbol lookup error: undefined symbol, ld.so cannot load library | pod_status_reason: CrashLoopBackOff | termination_reason: Error'</li><li>'event_types: BackOff, Started, Pulled | log_lines: Error: could not load configuration, panic: runtime error: invalid memory address, container exited with code 1 | pod_status_reason: CrashLoopBackOff | termination_reason: Error'</li><li>'event_types: BackOff, Pulled, Started | log_lines: standard_init_linux.go: exec user process caused: exec format error, container cannot start, back-off restarting failed container | pod_status_reason: CrashLoopBackOff | termination_reason: Error'</li></ul> |
| 7     | <ul><li>'event_types: FailedCreate | log_lines: exceeded quota: memory-limit, requested memory 2Gi exceeds remaining quota 512Mi | pod_status_reason: None | termination_reason: None'</li><li>'event_types: FailedCreate | log_lines: forbidden: cannot create resource pods: LimitRange cpu default exceeded, minimum cpu requirement not met | pod_status_reason: None | termination_reason: None'</li><li>'event_types: FailedCreate | log_lines: namespace resource quota prevents scaling, cannot allocate additional replicas, quota limit reached | pod_status_reason: None | termination_reason: None'</li></ul>                                                                                                                               |
| 4     | <ul><li>'event_types: Unhealthy | log_lines: connection timed out to 10.96.0.15:5432, network policy blocking traffic, ETIMEDOUT on service call | pod_status_reason: None | termination_reason: None'</li><li>'event_types: Unhealthy | log_lines: gRPC call failed UNAVAILABLE: network policy blocking port 443, inter-service communication denied | pod_status_reason: None | termination_reason: None'</li><li>'event_types: Unhealthy | log_lines: EHOSTUNREACH no route to host, network policy preventing pod communication, cilium dropped packet | pod_status_reason: None | termination_reason: None'</li></ul>                                                                                                                             |
| 1     | <ul><li>'event_types: BackOff, Unhealthy | log_lines: grpc: failed to resolve dns, name resolution error, could not connect: dns resolution failed | pod_status_reason: CrashLoopBackOff | termination_reason: Error'</li><li>'event_types: Unhealthy | log_lines: getaddrinfo ENOTFOUND cartservice, dns lookup failed, name resolution temporarily unavailable | pod_status_reason: None | termination_reason: None'</li><li>'event_types: BackOff | log_lines: requests.exceptions.ConnectionError: DNS resolution failed, urllib3 NewConnectionError: Failed to establish connection, dns error | pod_status_reason: CrashLoopBackOff | termination_reason: Error'</li></ul>                                                                        |
| 3     | <ul><li>'event_types: Unhealthy, Killing | log_lines: Liveness probe failed: timeout exceeded, health endpoint did not respond within deadline | pod_status_reason: CrashLoopBackOff | termination_reason: Error'</li><li>'event_types: Unhealthy, Killing | log_lines: Liveness probe failed: dial tcp timeout, container not responding on expected port | pod_status_reason: CrashLoopBackOff | termination_reason: Error'</li><li>'event_types: Unhealthy, Killing | log_lines: Liveness probe failed: connection refused, Container liveness probe failed, restarting container | pod_status_reason: CrashLoopBackOff | termination_reason: Error'</li></ul>                                                                                       |
| 2     | <ul><li>'event_types: Failed, BackOff | log_lines: | pod_status_reason: ImagePullBackOff | termination_reason: None'</li><li>'event_types: Failed | log_lines: Error: ErrImagePull, Back-off pulling image, failed to pull and unpack image | pod_status_reason: ImagePullBackOff | termination_reason: None'</li><li>'event_types: Failed, BackOff | log_lines: dial tcp: lookup registry.example.com: no such host, image pull failed for registry.example.com/app:latest | pod_status_reason: ImagePullBackOff | termination_reason: None'</li></ul>                                                                                                                                                                                                 |

## Uses

### Direct Use for Inference

First install the SetFit library:

```bash
pip install setfit
```

Then you can load this model and run inference.

```python
from setfit import SetFitModel

# Download from the 🤗 Hub
model = SetFitModel.from_pretrained("setfit_model_id")
# Run inference
preds = model("event_types: FailedCreate | log_lines: Error creating: pods is forbidden: exceeded quota, namespace staging ResourceQuota exceeded | pod_status_reason: None | termination_reason: None")
```

<!--
### Downstream Use

*List how someone could finetune this model on their own dataset.*
-->

<!--
### Out-of-Scope Use

*List how the model may foreseeably be misused and address what users ought not to do with the model.*
-->

<!--
## Bias, Risks and Limitations

*What are the known or foreseeable issues stemming from this model? You could also flag here known failure cases or weaknesses of the model.*
-->

<!--
### Recommendations

*What are recommendations with respect to the foreseeable issues? For example, filtering explicit content.*
-->

## Training Details

### Training Set Metrics
| Training set | Min | Median  | Max |
|:-------------|:----|:--------|:----|
| Word count   | 11  | 22.9412 | 28  |

| Label | Training Sample Count |
|:------|:----------------------|
| 0     | 7                     |
| 1     | 7                     |
| 2     | 6                     |
| 3     | 6                     |
| 4     | 6                     |
| 5     | 7                     |
| 6     | 6                     |
| 7     | 6                     |

### Training Hyperparameters
- batch_size: (16, 16)
- num_epochs: (1, 1)
- max_steps: -1
- sampling_strategy: oversampling
- num_iterations: 20
- body_learning_rate: (2e-05, 2e-05)
- head_learning_rate: 2e-05
- loss: CosineSimilarityLoss
- distance_metric: cosine_distance
- margin: 0.25
- end_to_end: False
- use_amp: False
- warmup_proportion: 0.1
- l2_weight: 0.01
- seed: 42
- eval_max_steps: -1
- load_best_model_at_end: False

### Training Results
| Epoch  | Step | Training Loss | Validation Loss |
|:------:|:----:|:-------------:|:---------------:|
| 0.0078 | 1    | 0.1717        | -               |
| 0.3906 | 50   | 0.0721        | -               |
| 0.7812 | 100  | 0.0095        | -               |

### Framework Versions
- Python: 3.13.12
- SetFit: 1.1.3
- Sentence Transformers: 5.2.3
- Transformers: 4.51.3
- PyTorch: 2.10.0+cpu
- Datasets: 4.6.0
- Tokenizers: 0.21.4

## Citation

### BibTeX
```bibtex
@article{https://doi.org/10.48550/arxiv.2209.11055,
    doi = {10.48550/ARXIV.2209.11055},
    url = {https://arxiv.org/abs/2209.11055},
    author = {Tunstall, Lewis and Reimers, Nils and Jo, Unso Eun Seo and Bates, Luke and Korat, Daniel and Wasserblat, Moshe and Pereg, Oren},
    keywords = {Computation and Language (cs.CL), FOS: Computer and information sciences, FOS: Computer and information sciences},
    title = {Efficient Few-Shot Learning Without Prompts},
    publisher = {arXiv},
    year = {2022},
    copyright = {Creative Commons Attribution 4.0 International}
}
```

<!--
## Glossary

*Clearly define terms in order to be accessible across audiences.*
-->

<!--
## Model Card Authors

*Lists the people who create the model card, providing recognition and accountability for the detailed work that goes into its construction.*
-->

<!--
## Model Card Contact

*Provides a way for people who have updates to the Model Card, suggestions, or questions, to contact the Model Card authors.*
-->