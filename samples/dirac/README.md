# Sample DIRAC Transformation Bundles

This directory contains sample DIRAC transformation data that can be used
as input to the DIRAC-input Workflow Orchestrator
(`dirac_orchestrator.py`).

## Structure

```
Transformations/
  GenSimFull.transformation.json   # Transformation definition
PluginInput/
  GenSimFull.inputdata.json        # Per-file input data (LFN -> metadata)
```

## Origin

These samples were produced by the
[CMSDiracAux](https://github.com/todor-ivanov/CMSDiracAux) translator
(`wmc2transf.py` + `runLocalTransformation.py`), which converts WMCore
ReqMgr2 workflow data into DIRAC transformation artifacts.

## Usage

Point the DIRAC orchestrator at this directory:

```bash
python -m workflow_orchestrator.dirac_orchestrator \
    --config config/dirac_orchestrator.yaml --once
```

Or set `input_dir` in `config/dirac_orchestrator.yaml` to this path.
