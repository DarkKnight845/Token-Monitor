import asyncio
import json
import logging
from datetime import datetime, UTC, timezone
from typing import Any

import boto3
from dotenv import load_dotenv
import os
from web3 import Web3
from websockets import connect
from web3.middleware import ExtraDataToPOAMiddleware

load_dotenv()

WSS_URL = os.environ.get("WSS_URL")
AWS_ACCESS_KEY_ID = os.environ.get("AWS_ACCESS_KEY_ID")
AWS_SECRET_KEY = os.environ.get("AWS_SECRET_KEY")
AWS_REGION = os.environ.get("AWS_REGION")

BEP20_BYTECODE_SIGNATURE = "0x60806040"
w3 = Web3(Web3.LegacyWebSocketProvider(WSS_URL))
w3.middleware_onion.inject(ExtraDataToPOAMiddleware, layer=0)
my_stream_name = 'BSC-Data-Stream'

kinesis_client = boto3.client('kinesis',
                              region_name=AWS_REGION,
                              aws_access_key_id=AWS_ACCESS_KEY_ID,
                              aws_secret_access_key=AWS_SECRET_KEY,

                              )
TOKEN_ABI = json.dumps([
    {"constant": True, "inputs": [], "name": "name", "outputs": [{"name": "", "type": "string"}], "type": "function"},
    {"constant": True, "inputs": [], "name": "symbol", "outputs": [{"name": "", "type": "string"}], "type": "function"},
    {"constant": True, "inputs": [], "name": "decimals", "outputs": [{"name": "", "type": "uint8"}],
     "type": "function"},
    {"constant": True, "inputs": [], "name": "totalSupply", "outputs": [{"name": "", "type": "uint256"}],
     "type": "function"}
])

token_list: list[dict[str, Any]] = []


def append_to_json(token, filename='tokens.jsonl'):
    with open(filename, 'a') as file:
        json.dump(token, file)
        file.write('\n')


async def listen_for_mints():
    is_connect = w3.is_connected()
    if not is_connect:
        print(f"Failed to connect to BSC network. Trying to connect again")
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
                            print(f"New block received: {block_number}")

                            # Process the block for token creations
                            process_new_block(block_number)

                except Exception as e:
                    logging.error("⚠️ Error:", e)
                    await asyncio.sleep(2)
                    break
    except Exception as e:
        print(f"WebSocket Error: {e}")


def get_contract_creation_time(tx_hash):
    tx = w3.eth.get_transaction(tx_hash)
    block = w3.eth.get_block(tx["blockNumber"])
    timestamp = block["timestamp"]

    created_time = datetime.fromtimestamp(timestamp, tz=timezone.utc)
    return created_time.strftime("%Y-%m-%d %H:%M:%S UTC")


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
                        if "error" not in token_info:
                            timestamp = get_contract_creation_time(tx_hash)
                            token_info['tokenUrl'] = f'https://bscscan.com/token/{contract_address}'
                            token_info['contractAddress'] = contract_address
                            token_info['contractCreator'] = receipt['from']
                            token_info['gasPrice'] = tx_dict['gasPrice']
                            token_info['blockNumber'] = block_number
                            token_info['txHash'] = tx_hash
                            token_info['timestamp'] = timestamp
                            token_list.append(token_info)
                            print(f"🚀 Token Info: {token_info}")
                            send_data_to_kinesis(token_info, contract_address)

                        else:
                            print(token_info["error"])
    except Exception as e:
        print(f"Error processing block {block_number}: {str(e)}")


def send_data_to_kinesis(json_data: dict, token_address: str):
    put_response = kinesis_client.put_record(
        StreamName=my_stream_name,
        Data=json.dumps(json_data),
        PartitionKey=token_address)
    print(put_response)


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
    contract_address_ = "0xc73ABF7F2e9Ee98AB6488c19fD0ef16390bc75ee"  #0x28306b83a3B871E6c37F4C6634d8f68a5a97b97c

    # creator_meta_data_ = get_contract_creator_info(contract_address_)
    # print(creator_meta_data_)
    # token_info_ = get_token_info(contract_address_)
    # print(token_info_)
    #
    # if "error" not in token_info_:
    #     token_info_['BSCScan'] = f'https://bscscan.com/token/{contract_address_}'
    #     print(token_info_)
    # else:
    #     print(token_info_)
