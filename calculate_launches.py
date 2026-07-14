import requests 
import numpy as np
import pandas as pd 
import json 
import dlt 
import asyncio 
import aiohttp
import websockets
import httpx
import datetime
import webbrowser

data_queue = asyncio.Queue()
ndata_queue = asyncio.Queue() 

WS_TIMEOUT = 5
ASYNC_SLEEP = 1



# websocket handler 

async def websocket_listener(): 
    while True: 
        try: 
            async with aiohttp.ClientSession() as session: 

                headers = { 
                    "Upgrade": "websocket",
                    "Connection": "Upgrade"
                }

                async with session.ws_connect("wss://api.dexscreener.com/token-profiles/latest/v1", headers=headers) as ws: 
                    print("Connected to Dexscreener API")
                    while True: 
                        msg = await asyncio.wait_for(ws.receive(), timeout=WS_TIMEOUT)

                        match msg.type: 
                            case aiohttp.WSMsgType.TEXT: 
                                raw_string = msg.data 
                                parsed_json = json.loads(raw_string)

                                token_list = []

                                if isinstance(parsed_json, dict):
                                    token_list = parsed_json.get("data", [])
                                elif isinstance(parsed_json, list):
                                    token_list = parsed_json 
                                else: 
                                    token_list = []  

                                """"
                                if token_list:
                                    print(f"Received packet with {len(token_list)} tokens")
                                """
                                
                                for token in token_list: 
                                    if (token.get("chainId") == "solana"):  
                                        
                                        address = token.get("tokenAddress")
                                        await data_queue.put(address)

                                        #print(json.dumps(token, indent=4))
                            case aiohttp.WSMsgType.CLOSED | aiohttp.WSMsgType.ERROR: 
                                break 
        except (aiohttp.ClientError, asyncio.TimeoutError) as e: 
            print(f"Dexscreener Connection Lost {e}, Retrying in {ASYNC_SLEEP} second...")
            await asyncio.sleep(ASYNC_SLEEP) 
            

# fetch all the metrics / data (REST API)

async def fetch_pair_data(): 
    chainId = "solana"

    client = httpx.AsyncClient(timeout=WS_TIMEOUT) 
    try: 
        
        while True: 
        
            try: 
                address = await data_queue.get()
                
                #
                ##response = await client.get(
                ##        f"https://api.dexscreener.com/token-pairs/v1/{chainId}/{address}",
                ##        headers={"Accept":"*/*"},)
                
                response = await asyncio.wait_for(client.get(
                        f"https://api.dexscreener.com/token-pairs/v1/{chainId}/{address}",
                        headers={"Accept":"*/*"},), timeout=WS_TIMEOUT)


                response.raise_for_status()

                data = response.json()

                # transform data 

                processed_data = process_token_data(data)

                #normalize data
                # calculate metric data and add to ndata

                ndata = await normalize_data(processed_data)
                
                ##print(f"processed {len(ndata)} rows")
                ##
                #print(ndata.to_string())
                #print(ndata.columns.tolist())

                ndata = calculate_metrics(ndata)
 
                await ndata_queue.put(ndata)
                

                print(json.dumps(processed_data, indent=4))

            except Exception as e: 
                print(f"Error fetching Data: {e}")
            
            finally: 
                data_queue.task_done() 

    except asyncio.CancelledError:
            await client.aclose()


def process_token_data(data): 

    valid_pairs = [] 

    try: 
        for pair in data: 
            #remove token if no liquidity entry 
            if not pair.get("liquidity"): 
                continue 

            # remove any unneccesary data (i.e. info stuff / url )
    
            ## del url 
            pair.pop("url", None)
            
            ## remove info data 
            info_dict = pair.get("info")
            if isinstance(info_dict, dict): 

                info_keys_remove = ["imageUrl", "header", "openGraph", "websites"]

                for keys in info_keys_remove: 
                    info_dict.pop(keys, None)


            """ remove website data 
            websites_dict = pair.get("info").get("websites")            
            if isinstance(websites_dict, dict): 
                websites_keys_remove = ["url", "label"]

                for keys in websites_keys_remove: 
                    websites_dict.pop(keys, None)
            """
            
            # convert unix timestamps 
            ms_time =  pair.get("pairCreatedAt")

            if ms_time: 
               dt_utc = datetime.datetime.fromtimestamp(ms_time / 1000, datetime.timezone.utc)
               formatted_time = dt_utc.strftime('%Y-%m-%dT%H:%M:%SZ') 
               pair["pairCreatedAt"] = formatted_time 

            valid_pairs.append(pair)

        return valid_pairs 
    except Exception as e: 
        print(f"Error processing Data internal:  {e}")
        return []
   

"""
async def process_token_data(data): 

    valid_pairs = []

    try: 
        for pair in data("pairs", []): 
            
            # remove token if no liqudity entry 

            if not pair.get("liquidity"): 
                continue

            # convert unix timestamps 
            ms_time =  pair.get("pairCreatedAt")
            
            if ms_time: 
                dt_utc = datetime.datetime.fromtimestamp(ms_time / 1000, datetime.timezone.utc)
                formatted_time = dt_utc.strftime('%Y-%m-%dT%H:%M:%SZ')
                pair["pairCreatedAt"] = formatted_time

                valid_pairs.append(pair)
                
            else: 
                formatted_time = "N/A"
                return None 
            
        data["pairs"] = valid_pairs
        return data 

    except Exception as e: 

        print(f"Error processing Data: {e}")
        return data 
"""

async def normalize_data(data): 
    try: 
        df = await asyncio.to_thread(pd.json_normalize, data)
        return df
    except Exception as e: 
        print(f"Error normalizing Data: {e}")
        return None 
    


def calculate_metrics(df):

    if df.empty:
        return df 

    try: 
        ## liquidity mcap ratio   
        df["liq_pct_mcap"] = df["liquidity.usd"] / df["marketCap"]

        ## fdv mcap ratio 
        df["fdv_pct_mcap"] = df["fdv"] / df["marketCap"]

        scaling = {"m5": 288, "h1": 24, "h6": 4, "h24": 1}

        for tf, factor in scaling.items(): 
            ## buy sell ratios 
            df[f"buy_sell_ratio_{tf}"] = df[f"txns.{tf}.buys"] / df[f"txns.{tf}.sells"].clip(lower=1e-9)  ## no division by zero, but if 0 sells then ratio will be massive (implying no sells in 5m, but we need non-zero for models in the future) 
            
            ## volume liquidity ratio 
            ## we scale the timeframes so that different tf ratios are comparable for the volumes (when we put into future models that is...)

            scaled_volume = df[f"volume.{tf}"] * factor

            df[f"volume_liq_ratio_{tf}"] = scaled_volume / df["liquidity.usd"].clip(lower=1e-9)

        ## age created (minutes/hours)
        now_utc = datetime.datetime.now(datetime.timezone.utc)
        created_utc = pd.to_datetime(df["pairCreatedAt"])
        age_timedelta = now_utc - created_utc

        df["ageMinutes"] = (age_timedelta.dt.total_seconds() // 60).astype(int)
    
        return df 
    except Exception as e: 
        print(f"Error calculating metrics {e}")
        return None 
    

#async def periodic_update_loop(data): 
## updates data with fresh data from websocket/rest apis 
## requires snapshot 


#async def save_to_databse(): 
## duckdb stuff 




    



async def main(): 

    results = await asyncio.gather(
        websocket_listener(), 
        fetch_pair_data(),
        return_exceptions=True
    )
    

    for result in results: 
        if isinstance(result, Exception): 
            print(f"Task Crash Detected: {result}")


if __name__ == "__main__": 
    asyncio.run(main())
    
