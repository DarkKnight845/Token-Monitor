import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Any
import requests
from dotenv import load_dotenv
import os
from web3 import Web3, HTTPProvider
from websockets import connect

load_dotenv()
UTC = timezone.utc  

BSC_BASE_URL = os.environ.get("BSC_BASE_URL")
API_KEY = os.environ.get("API_KEY")
WSS_URL = os.environ.get("WSS_URL")
HTTP_URL = os.environ.get("HTTP_URL")

TRANSFER_TOPIC = Web3.keccak(text="Transfer(address,address,uint256)").hex()
ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"
ZERO_TOPIC = "0x" + "0" * 24 + ZERO_ADDRESS[2:]

web3_ws = Web3(Web3.LegacyWebSocketProvider(WSS_URL))
web3_http = Web3(HTTPProvider(HTTP_URL))

ERC20_ABI = [
    {"constant": True, "name": "name", "outputs": [{"name": "", "type": "string"}], "type": "function"},
    {"constant": True, "name": "symbol", "outputs": [{"name": "", "type": "string"}], "type": "function"},
    {"constant": True, "name": "totalSupply", "outputs": [{"name": "", "type": "uint256"}], "type": "function"},
]


def ensure_hex_prefix(s):
    return s if s.startswith("0x") else "0x" + s


token_list = []

def save_to_json(data, filename='tokens.json'):
    with open(filename, 'a') as f:
        json.dump(data, f)
        f.write("\n")


async def listen_for_mints():
    async with connect(WSS_URL) as ws:
        print("🔌 Connected to BSC WebSocket")

        await ws.send(json.dumps({
            "id": 1,
            "method": "eth_subscribe",
            "params": [
                "logs",
                {
                    "topics": [ensure_hex_prefix(TRANSFER_TOPIC), ZERO_TOPIC]
                }
            ],
            "jsonrpc": "2.0"
        }))

        while True:
            try:
                message = await ws.recv()
                received_data = json.loads(message)
                if "params" in received_data:
                    log = received_data["params"]["result"]
                    token_address = Web3.to_checksum_address(log["address"])
                    to = "0x" + log["topics"][2][-40:]
                    amount = int(log["data"], 16) if log["data"] != "0x" else 0
                    block_number = int(log["blockNumber"], 16)
                    tx_hash = log["transactionHash"]

                    name, symbol, supply = fetch_token_metadata(token_address)
                    creator_meta_data = get_contract_creator_info(token_address, block_number)

                    # Output
                    print(f"\n🆕 Mint Detected")

                    token = {
                        "tokenAddress": token_address,
                        "tokenName": name,
                        "symbol": symbol,
                        "totalSupply": supply,
                        "mintedTo": to,
                        "rawAmount": amount,
                        "txHash": tx_hash
                    }

                    if creator_meta_data is not None:
                        token.update(creator_meta_data)
                    print(token)
                    logging.info(token)
                    token_list.append(token)
                    save_to_json(token_list) 

                elif "error" in received_data:
                    raise
                print(token_list)
            except Exception as e:
                logging.error("⚠️ Error:", e)
                await asyncio.sleep(2)
                break


def get_contract_creator_info(contract_address: str, block_number: int) -> dict[str, Any] | None:
    creator_result = {}
    creation_url = (
        f"{BSC_BASE_URL}?module=contract&chainid=56&action=getcontractcreation"
        f"&contractaddresses={contract_address}"
        f"&apikey={API_KEY}"
    )
    creation_response = requests.get(creation_url)

    try:

        if creation_response.status_code == 200:
            response = creation_response.json()
            result = response["result"][0]
            token_creator = Web3.to_checksum_address(result["contractCreator"])
            creator_result['contractCreator'] = token_creator
    except Exception as e:
        logging.error(e.__str__())
        return None

    # Step 2: Get timestamp from transaction
    block_url = (
        f"{BSC_BASE_URL}?module=block&chainid=56&action=getblockreward"
        f"&blockno={block_number}"
        f"&apikey={API_KEY}"
    )
    block_response = requests.get(block_url).json()

    try:
        timestamp = int(block_response["result"]["timeStamp"])
        time_created = datetime.fromtimestamp(timestamp, UTC).strftime("%Y-%m-%d %H:%M:%S")
        creator_result['time_created'] = time_created
    except Exception as e:
        logging.error(e.__str__())
        return creator_result

    return creator_result


def fetch_token_metadata(address):
    try:
        token = web3_http.eth.contract(address=address, abi=ERC20_ABI)
        name = token.functions.name().call()
        symbol = token.functions.symbol().call()
        supply = token.functions.totalSupply().call()
        return name, symbol, supply
    except Exception as e:
        logging.error(e.__str__())
        return "N/A", "N/A", 0


logging.basicConfig(
    filename='bsc.log',
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

if __name__ == "__main__":
    aToken = {'tokenAddress': '0x29280091Fa7F3ABe4739Ad5f1f7C5287feAf7736', 'tokenName': 'TLN Plus', 'symbol': 'TLN+',
              'totalSupply': 44660742691023441465254968, 'mintedTo': '0x1c759e94c518016e95f6120fc6c81e0756ff7452',
              'creatorWallet': 'Unknown', 'timeCreated': 'Unknown', 'rawAmount': 73896463000000000000,
              'txHash': '0xa0576b0d3c9e0ae5c5fd653868142d1f20e8bee385c91adf6b693275bd07949b'}
    creator = get_contract_creator_info(aToken['tokenAddress'], int("0x2e17deb", 16))
    logging.info(creator)
