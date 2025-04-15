import asyncio
import json
import logging
from datetime import datetime, UTC
from typing import Any

import aiohttp
import requests
from aiohttp import ClientSession
from dotenv import load_dotenv
import os
from web3 import Web3, HTTPProvider
from websockets import connect
from web3.middleware import ExtraDataToPOAMiddleware

load_dotenv()

BSC_BASE_URL = os.environ.get("BSC_BASE_URL")
API_KEY = os.environ.get("API_KEY")
WSS_URL = os.environ.get("WSS_URL")
HTTP_URL = os.environ.get("HTTP_URL")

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

token_list: list[dict[str, Any]] = []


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
                            print(f"New block received: {block_number}")

                            # Process the block for token creations
                            await process_new_block(block_number)

                except Exception as e:
                    logging.error("⚠️ Error:", e)
                    await asyncio.sleep(2)
                    break
    except Exception as e:
        print(f"WebSocket Error: {e}")


async def get_contract_creator_info(contract_address: str) -> dict[str, Any]:
    creator_result = {}
    params = {
        'module': "contract",
        'chainid': "56",
        'action': "getcontractcreation",
        'contractaddresses': contract_address,
        'apikey': API_KEY
    }

    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(BSC_BASE_URL, params=params, timeout=10) as resp:
                creation_response = await resp.json()
                if creation_response['result'] is not None:
                    result = creation_response["result"][0]
                    token_creator = Web3.to_checksum_address(result["contractCreator"])
                    creator_result['contractCreator'] = token_creator
                    time_created = datetime.fromtimestamp(int(result['timestamp']), UTC).strftime("%Y-%m-%d %H:%M:%S")
                    creator_result['timeCreated'] = time_created
                    creator_result['txHash'] = result['txHash']
                    return creator_result

    except Exception as e:
        logging.error(e.__str__())

    return creator_result


async def process_new_block(block_number):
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
                        creator_meta_data = await get_contract_creator_info( contract_address)
                        if "error" not in token_info:
                            token_info['tokenUrl'] = f'https://bscscan.com/token/{contract_address}'
                            token_info['contractAddress'] = contract_address
                            token_info['blockNumber'] = block_number
                            token_info.update(creator_meta_data)
                            token_list.append(token_info)
                            print(f"🚀 Token Info: {token_info}")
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
