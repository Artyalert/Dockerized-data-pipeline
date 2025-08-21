import requests, psycopg2, os

api_key = os.getenv("STOCK_API_KEY")
url = f"https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol=IBM&apikey={api_key}"

response = requests.get(url)
data = response.json()
print(data)  # Debug
