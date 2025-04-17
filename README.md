# BSC Token Minting Monitor
This project allow you to tracks newly minted tokens, extracts key metadata (e.g. name, symbol, supply, creator wallet), and stores this data in an hourly partitioned format for easy querying and analysis.

# Features
- 🔌 **Real-time WebSocket connection** to the BSC node
- 🔎 **Scans each new block** for smart contract deployments
- 🦮 **Identifies BEP-20 token contracts** via bytecode signature
- 📊 **Extracts token metadata** listen to on chain transaction on BSC network using `Web3`, `websocket` and `quicknode` (name, symbol, decimals, total supply)
- ⏱️ **Fetches creation timestamp and creator address**
- 📝 **Logs data to a `.jsonl` file** locally
- ☁️ **Streams token info to AWS Kinesis** for cloud integration
- ♒ **Data Streaming:** Send data to AWS data stream using `Kinesis`and `Boto`.
- 🪣 **Data Dump:** Storing raw data in AWS s3 bucket
- 📈 **Analysis:** Using AWS Glue to transform, analysis, and partition Data
- 🫙**Storage:** AWS Postgres stores clean data
---

## ⚖️ Tech Stack

- [Python 3.11+](https://www.python.org/)
- [Web3.py](https://web3py.readthedocs.io/)
- [Boto3 (AWS SDK)](https://boto3.amazonaws.com/v1/documentation/api/latest/index.html)
- [dotenv](https://pypi.org/project/python-dotenv/)
- [AWS Kinesis](https://aws.amazon.com/kinesis/)
- [Binance Smart Chain (BSC)](https://bscscan.com/)
- Install dependencies:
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

---
## 📂 Project Structure

```
.
├──src
   └──__init__.py
   └──config.py
   └──data_stream_lambda.py
   └──extract_data.py         # script for extracting newly minted token
├── main.py                  # Main script for real-time monitoring
├── tokens.jsonl            # Local log of detected tokens
├── .env                    # Environment variables
├── bsc.log                 # Log file
└── README.md               # You're here
```

---



## Architecture
![Architecture Screenshot](screenshot/bsc-token-architecture.png)

---

## ⚙️ Environment Variables

Create a `.env` file in the root directory with the following keys:

```env
WSS_URL=wss://your-bsc-node-url
AWS_ACCESS_KEY_ID=your-aws-access-key-id
AWS_SECRET_KEY=your-aws-secret-key
AWS_REGION=your-aws-region
AWS_SESSION_TOKEN=your-aws-session-token (if applicable)

### Steps
1. Clone the repository:
   ```sh
   git clone https://github.com/Data-Epic/BSC-Token-Minting-Monitor
   cd BSC-Token-Minting-Monitor
   ```
## 🚀 How It Works

1. Connects to BSC WebSocket via `eth_subscribe`.
2. On every new block:
   - Loops through transactions.
   - Detects contract creations (`to == None`).
   - Matches bytecode with BEP-20 signature.
   - Extracts metadata using minimal ABI.
   - Saves data locally and streams to AWS Kinesis.

---

## 🥪 Running the Script

```bash
python main.py
```

---

## 🐍 Dependencies

Install via pip:

```bash
pip install -r requirements.txt
```

> Sample `requirements.txt`:
```txt
web3
boto3
python-dotenv
websockets
```

---

## 📤 AWS Kinesis Output

Data is streamed to the Kinesis stream named:
```
BSC-Data-Stream
```

Each record includes:
```json
{
  "name": "TokenName",
  "symbol": "TKN",
  "decimals": 18,
  "totalSupply": 1000000,
  "contractAddress": "0x...",
  "contractCreator": "0x...",
  "gasPrice": 5000000000,
  "blockNumber": 12345678,
  "txHash": "0x...",
  "timestamp": "2025-04-17 14:33:45 UTC",
  "tokenUrl": "https://bscscan.com/token/0x..."
}
```

---

## 🛡️ Notes & Considerations

- You must provide a WebSocket endpoint 
- Only detects tokens created via direct contract deployment (not proxies).
- Ensure Kinesis stream exists and is accessible with your AWS credentials.

---

## 📓 License


---

## ✨ Contributions
Damilola
Zainab
Adeyemi
Michael

Issues and PRs are welcome! If you have ideas for performance improvements, additional chains (like Ethereum or Arbitrum), or integrations (Kafka, DBs, etc.), feel free to contribute.

---

## Author
**Team A(Data Cloud Miner)**

