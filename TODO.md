For later:
- Enrich DSL to support the operations we have today on step level on meta-instruction
```text
^[step="Data Collection"]
[step="Data Preparation"|"Data Modeling", meta=[algo_family="toto"] -> [algo_family="tata"]+]*
[step!="Save Results", meta=[function="titi"]]
[step="Model Deployment"]$
```