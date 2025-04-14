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
from web3.middleware import ExtraDataToPOAMiddleware

load_dotenv()
UTC = timezone.utc  

BSC_BASE_URL = os.environ.get("BSC_BASE_URL")
API_KEY = os.environ.get("API_KEY")
WSS_URL = os.environ.get("WSS_URL")
HTTP_URL = os.environ.get("HTTP_URL")

TRANSFER_TOPIC = Web3.keccak(text="Transfer(address,address,uint256)").hex()
ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"
ZERO_TOPIC = "0x" + "0" * 24 + ZERO_ADDRESS[2:]

BEP20_BYTECODE_SIGNATURE = "0x60806040"
w3 = Web3(Web3.LegacyWebSocketProvider(WSS_URL))
w3.middleware_onion.inject(ExtraDataToPOAMiddleware, layer=0)
web3_http = Web3(HTTPProvider(HTTP_URL))

TOKEN_ABI = json.dumps([
    {"constant": True, "inputs": [], "name": "name", "outputs": [{"name": "", "type": "string"}], "type": "function"},
    {"constant": True, "inputs": [], "name": "symbol", "outputs": [{"name": "", "type": "string"}], "type": "function"},
    {"constant": True, "inputs": [], "name": "decimals", "outputs": [{"name": "", "type": "uint8"}],
     "type": "function"},
    {"constant": True, "inputs": [], "name": "totalSupply", "outputs": [{"name": "", "type": "uint256"}],
     "type": "function"}
])

token_list = []

def append_to_json(token, filename='tokens.jsonl'):
    with open(filename, 'a') as file:
        json.dump(token, file)
        file.write('\n')


async def listen_for_mints():
    if not w3.is_connected():
        print(f"Failed to connect to BSC network. Please check your QuickNode WebSocket endpoint.")
        return
    try:
        async with connect(WSS_URL) as ws:
            print("🔌 Connected to BSC WebSocket")
            await ws.send(json.dumps({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_subscribe",
                "params": ["newHeads"]
            }))
            response = await ws.recv()
            subscription_data = json.loads(response)
            subscription_id = subscription_data.get("result")

            while True:
                try:
                    message = await ws.recv()
                    message_data = json.loads(message)

                    # Check if this is a subscription notification
                    if (message_data.get("method") == "eth_subscription" and
                            message_data.get("params", {}).get("subscription") == subscription_id):

                        # Extract block number from the notification
                        block_data = message_data["params"]["result"]
                        block_number_hex = block_data.get("number")
                        if block_number_hex:
                            block_number = int(block_number_hex, 16)
                            print(f"New block received: #{block_number}")

                            # Process the block for token creations
                            process_new_block(block_number)

                except Exception as e:
                    logging.error("⚠️ Error:", e)
                    await asyncio.sleep(2)
                    break
    except Exception as e:
        print(f"WebSocket Error: {e}")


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


def process_new_block(block_number):
    try:
        block = get_safe_block(block_number)
        transactions = block.get("transactions", []) if isinstance(block, dict) else block.transactions

        # Check each transaction in the block
        for tx in transactions:
            tx_dict = dict(tx)
            # Check if it's a contract creation with BEP20 signature

            if tx_dict['to'] is None:
                input_data = tx_dict['input']
                if isinstance(input_data, bytes):
                    input_data = input_data.hex()
                if not input_data.startswith('0x'):
                    input_data = '0x' + input_data

                if input_data.startswith(BEP20_BYTECODE_SIGNATURE):
                    tx_hash = tx_dict['hash'].hex() if isinstance(tx_dict['hash'], bytes) else tx_dict['hash']
                    print(f"\n🔔 Potential new token detected in block #{block_number}")

                    # Get the transaction receipt to find the contract address
                    receipt = w3.eth.get_transaction_receipt(tx_hash)
                    if receipt and receipt['contractAddress']:
                        contract_address = receipt['contractAddress']
                        print(f"🚀 New token deployed at: {contract_address}")

                        # get token information
                        token_info = get_token_info(contract_address)
                        creator_meta_data = get_contract_creator_info(contract_address, block_number)


                        if "error" not in token_info:
                            token_info['BSCScan'] = f'https://bscscan.com/token/{contract_address}'
                            token_list.append(token_info.update(creator_meta_data))
                            print(token_info)
                            append_to_json(token_info)
                        else:
                            print(token_info["error"])
    except Exception as e:
        print(f"Error processing block {block_number}: {str(e)}")


def get_safe_block(block_number):
    try:
        return w3.eth.get_block(block_number, full_transactions=True)
    except ValueError as e:
        if "extraData" in str(e):
            block_data = w3.provider.make_request(
                "eth_getBlockByNumber",
                [hex(block_number) if isinstance(block_number, int) else block_number, True]
            )
            if "result" in block_data and block_data["result"]:
                result = block_data["result"]

                if result.get("transactions") and isinstance(result["transactions"], list):
                    for i, tx in enumerate(result["transactions"]):
                        if isinstance(tx, str):
                            tx_data = w3.eth.get_transaction(tx)
                            result["transactions"][i] = tx_data

                return result
            else:
                raise Exception(f"Failed to get block {block_number}: {block_data}")
        else:
            raise


def get_token_info(token_address):
    try:
        token_contract = w3.eth.contract(address=token_address, abi=json.loads(TOKEN_ABI))

        # Call contract methods to get token information
        name = token_contract.functions.name().call()
        symbol = token_contract.functions.symbol().call()
        decimals = token_contract.functions.decimals().call()
        total_supply = token_contract.functions.totalSupply().call()
        formatted_supply = total_supply / (10 ** decimals)

        return {
            "name": name,
            "symbol": symbol,
            "decimals": decimals,
            "totalSupply": formatted_supply
        }
    except Exception as e:
        try:
            token_contract = web3_http.eth.contract(address=token_address, abi=TOKEN_ABI)
            name = token_contract.functions.name().call()
            symbol = token_contract.functions.symbol().call()
            decimals = token_contract.functions.decimals().call()
            total_supply = token_contract.functions.totalSupply().call()
            formatted_supply = total_supply / (10 ** decimals)
            return {
                "name": name,
                "symbol": symbol,
                "decimals": decimals,
                "totalSupply": formatted_supply
            }
        except Exception as e:
            return {"error": f"Could not fetch token details: {str(e)}"}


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
