# Which Nightly Digest Deployment to use?
```mermaid
%%{init: {"flowchart": {"wrappingWidth": 450}}}%%
flowchart TD
    Start([Which Nightly Digest Deployment should I use?]) --> OnSite{Where are you<br/>working?}

    OnSite -->|At the summit| Summit[Use <b>summit</b> <br/>summit-lsp.lsst.codes/nightlydigest]
    OnSite -->|At Base Test Stand| BTS[Use <b>base</b> <br/>base-lsp.lsst.codes/nightlydigest<br/><i>Shows test stand data</i>]
    OnSite -->|Remotely| HasSLAC{Do you have a <br/> SLAC / USDF account?}

    HasSLAC -->|Yes| UseUSDF[Use <b>USDF</b><br/> usdf-rsp.slac.stanford.edu/nightlydigest]

    HasSLAC -->|No| UsePublic[Use <b>Scientific Nightly Digest</b><br/>nightlydigest.lsst.cloud]
```

## If you are a developer of ND too:
```mermaid
%%{init: {"flowchart": {"wrappingWidth": 450}}}%%
flowchart TD
    Start([Which Nightly Digest Deployment should I use?]) --> OnSite{Where are you<br/>working?}

    OnSite -->|At the summit| Summit[Use <b>summit</b><br/>summit-lsp.lsst.codes/nightlydigest]
    OnSite -->|At Base Test Stand| BTS[Use <b>base</b><br/>base-lsp.lsst.codes/nightlydigest<br/><i>Shows test stand data</i>]
    OnSite -->|Remotely| HasSLAC{Do you have a<br/>SLAC / USDF account?}

    HasSLAC -->|Yes| USDFDev{Developing or<br/>testing changes?}
    USDFDev -->|Yes| UseUSDFDev[Use <b>usdf-dev</b><br/>usdf-rsp-dev.slac.stanford.edu/nightlydigest]
    USDFDev -->|No| UseUSDF[Use <b>USDF</b><br/>usdf-rsp.slac.stanford.edu/nightlydigest]

    HasSLAC -->|No| PubDev{Testing public<br/>dev features?}
    PubDev -->|Yes| UsePubDev[Use <b>public-dev</b>]
    PubDev -->|No| UsePublic[Use <b>Scientific Nightly Digest</b><br/>nightlydigest.lsst.cloud]
```