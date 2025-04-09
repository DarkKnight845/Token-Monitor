from dotenv import load_dotenv
import os

load_dotenv()

GRAPHQL_URL = os.environ.get("GRAPHQL_URL")
API_KEY = os.environ.get("API_KEY")
