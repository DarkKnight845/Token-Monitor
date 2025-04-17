# BSC Token Minting Monitor
This project allow you to tracks newly minted tokens, extracts key metadata (e.g. name, symbol, supply, creator wallet), and stores this data in an hourly partitioned format for easy querying and analysis.

# Features
- Extract: listen to on chain transaction on BSC network using `Web3`, `websocket` and `quicknode`
- Data Streaming: Send data to AWS data stream using `Kinesis`and `Boto`.
- Data Dump: Storing raw data in AWS s3 bucket
- Analysis: Using AWS Glue to transform, analysis, and partition Data
- Storage: AWS Postgres stores clean data

## Architecture
![Architecture Screenshot](screenshot/bsc-token-architecture.png)


## Installation
### Prerequisites
- Python 3.13+
- Poetry package manager
- AWS
- Quick Node

### Steps
1. Clone the repository:
   ```sh
   git clone https://github.com/Data-Epic/BSC-Token-Minting-Monitor
   cd BSC-Token-Minting-Monitor
   ```
2. Install dependencies:
   ```sh
   poetry install
   ```
## Usage
Run the parser with:
```sh
poetry run python -m main
```
## Dependencies
- `python-dotenv (>=1.0.1,<2.0.0)`
- `web3 (>=7.4.0,<8.0.0)`
- `boto3 (>=1.37.33,<2.0.0)`

## Author
**Team A(Data Cloud Miner)**

