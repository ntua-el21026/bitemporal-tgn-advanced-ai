# References and data sources

[Research protocol](PROTOCOL.md) · [Data and predictors](DATA.md) · [Statistical analysis](ANALYSIS.md)

The publications below identify the source architectures and statistical methods. Model labels in the study refer to the specific trained variants described in the data record. The calibration choices, restricted cohort, and comparison schedules belong to this study.

## Temporal graph models and evaluation

| Study component | Source |
|---|---|
| TGN | Rossi et al. (2020). [Temporal Graph Networks for Deep Learning on Dynamic Graphs](https://arxiv.org/abs/2006.10637). |
| DyRep | Trivedi, Farajtabar, Biswal, and Zha (2019). [DyRep: Learning Representations over Dynamic Graphs](https://research.google/pubs/dyrep-learning-representations-over-dynamic-graphs/). |
| JODIE | Kumar, Zhang, and Leskovec (2019). [Predicting Dynamic Embedding Trajectory in Temporal Interaction Networks](https://arxiv.org/abs/1908.01207). |
| TGAT | Xu et al. (2020). [Inductive Representation Learning on Temporal Graphs](https://arxiv.org/abs/2002.07962). |
| DyGFormer | Yu, Sun, Du, and Lv (2023). [Towards Better Dynamic Graph Learning: New Architecture and Unified Library](https://arxiv.org/abs/2303.13047). |
| Temporal evaluation and EdgeBank | Poursafaei, Huang, Pelrine, and Rabbany (2022). [Towards Better Evaluation for Dynamic Link Prediction](https://arxiv.org/abs/2207.10128). |
| Native evaluation | Huang et al. (2023). [Temporal Graph Benchmark for Machine Learning on Temporal Graphs](https://arxiv.org/abs/2307.01026). |

## Time and statistical methods

- Akidau et al. (2015). [The Dataflow Model](https://research.google/pubs/the-dataflow-model-a-practical-approach-to-balancing-correctness-latency-and-cost-in-massive-scale-unbounded-out-of-order-data-processing/). Background on event time and out-of-order processing. The study separately controls the time at which an event becomes available.
- Horvitz and Thompson (1952). [A Generalization of Sampling Without Replacement from a Finite Universe](https://doi.org/10.1080/01621459.1952.10483446). Basis for inverse-probability totals in the isolated-request estimand.
- Penn State, STAT 506. [Auxiliary Data and Ratio Estimation](https://online.stat.psu.edu/stat506/Lesson04). Background on ratio estimation and its approximation error.
- Owen (2007). [The Pigeonhole Bootstrap](https://arxiv.org/abs/0712.1111). Background on resampling crossed factors. The temporal blocking strategy is specific to this protocol.

## Source releases

| Study name | Public source | Use in this study |
|---|---|---|
| CollegeMsg | [SNAP temporal message network](https://snap.stanford.edu/data/CollegeMsg.html) | Historical comparison, diagnosis, and recovery |
| MOOC | [SNAP MOOC user actions](https://snap.stanford.edu/data/act-mooc.html) | Historical comparison, diagnosis, and recovery |
| Wikipedia | [Temporal Graph Benchmark, tgbl-wiki-v2](https://tgb.complexdatalab.com/docs/linkprop/) | Historical comparison and diagnosis |
| Email-EU | [SNAP email-Eu-core temporal network](https://snap.stanford.edu/data/email-Eu-core-temporal.html) | Historical comparison |
| GoogleLocal | [TGB-Seq GoogleLocal](https://huggingface.co/datasets/TGB-Seq/GoogleLocal) | Historical comparison |
| HighSchool2013 | [SocioPatterns high school contact and friendship networks](https://sociopatterns.org/datasets/high-school-contact-and-friendship-networks/) | Historical comparison |

The source pages describe access to the underlying releases. The custom partitions and evaluation schedules are defined in this repository. A later source revision must be reconciled with the original release before comparing results.
