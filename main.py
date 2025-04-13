# /usr/local/bin/python3.13
import asyncio

from src.extract_data import listen_for_mints

if __name__ == "__main__":
    # Run the asyncio event loop
    asyncio.run(listen_for_mints())
