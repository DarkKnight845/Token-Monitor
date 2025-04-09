# /usr/local/bin/python3.13
import asyncio

from src.extract_data import listen_to_graphql_event

if __name__ == "__main__":
    # Run the asyncio event loop
    asyncio.run(listen_to_graphql_event())
