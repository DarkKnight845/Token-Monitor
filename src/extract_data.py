import asyncio
import logging
from typing import Any

from gql import Client, gql
from gql.transport.websockets import WebsocketsTransport

query = """
        subscription MyQuery {
              EVM(network: bsc) {
                Calls(
                  where: {Call: {Create: true},
                    Arguments: {length: {ne: 0}},
                    Receipt: {ContractAddress: {not: "0x0000000000000000000000000000000000000000"}},
                    TransactionStatus: {Success: true},
                    Block: {Time: {since: "2025-04-08T18:40:51Z"}}
                  }
                ) {
                  Arguments {
                    Name
                    Value {
                      ... on EVM_ABI_Integer_Value_Arg {
                        integer
                      }
                      ... on EVM_ABI_String_Value_Arg {
                        string
                      }
                      ... on EVM_ABI_Address_Value_Arg {
                        address
                      }
                      ... on EVM_ABI_BigInt_Value_Arg {
                        bigInteger
                      }
                      ... on EVM_ABI_Bytes_Value_Arg {
                        hex
                      }
                      ... on EVM_ABI_Boolean_Value_Arg {
                        bool
                      }
                    }
                  }
                  Transaction {
                    Hash
                    Time
                  }
                  Receipt {
                    ContractAddress
                  }
                  Block {
                    Time
                  }
                }
              }
            }
    """


async def listen_to_graphql_event():
    try:
        transport = WebsocketsTransport(
            url="wss://streaming.bitquery.io/graphql?token=ory_at_70auLPXmXdFB2_g-OtKYx8tUfJbCYR59VMr0iEmRTmw"
                ".UVMqWGZAD0IlLuqXIl2c8vylcwXz3S8dUpH-F-8OlKw",
            headers={"Sec-WebSocket-Protocol": "graphql-ws",
                     "Content-Type": "application/json"}, ssl=True)

        await transport.connect()
        logging.log(1, "Connected")
        try:
            extract_data = await asyncio.wait_for(subscribe_and_print(transport), timeout=1000)
            print(extract_data)
        except asyncio.TimeoutError:
            logging.log(1, "Stopping subscription after 100 seconds.")

        await transport.close()
        logging.log(1, "Transport closed")
    except Exception as e:
        logging.error(e.__str__())


async def subscribe_and_print(transport: WebsocketsTransport) -> dict[str, Any]:
    try:
        async for result in transport.subscribe(gql(query)):
            extract_data = extract_token_data(result.data)

            return extract_data
    except asyncio.CancelledError:
        print("Subscription cancelled.")


def extract_token_data(response: dict[str, Any]):
    if not response.get("EVM", {}).get("Calls"):
        return None

    call = response["EVM"]["Calls"][0]

    token_data = {
        "contractAddress": call["Receipt"].get("ContractAddress"),
        "transactionHash": call["Transaction"].get("Hash"),
        "creationTime": call["Transaction"].get("Time")
    }

    for arg in call.get("Arguments", []):
        print(arg["Value"].values())
        token_data[arg["Name"]] = list(arg["Value"].values())[0]
    return token_data


if __name__ == "__main__":
    # Run the asyncio event loop
    data = {'EVM': {'Calls': [{'Arguments': [{'Name': 'name', 'Value': {'string': 'Wrapped MistCoin'}},
                                             {'Name': 'symbol', 'Value': {'string': 'WMC'}}, {'Name': 'maxSupply',
                                                                                              'Value': {
                                                                                                  'hex': '3466f88a8db1ad40c4a28218620e1c503eca21bb6872528709ca7911fb001c8b'}},
                                             {'Name': 'supply', 'Value': {'bigInteger': '100000000'}}],
                               'Block': {'Time': '2025-04-09T21:49:25Z'},
                               'Receipt': {'ContractAddress': '0x3cb31434eb78c20cd332e7f0e1d3237b6ed0b54e'},
                               'Transaction': {
                                   'Hash': '0xdcbabbf46061e5e4672d48dbfe5d2c9c941b6413a41f0f7c412eec1b03c75161',
                                   'Time': '2025-04-09T21:49:25Z'}}]}}
    extract_token_data(data)
