import pandas as pd 
import json

def transform(file):

    with open(file, 'r') as f:
        data = json.load(f)

    df = pd.DataFrame(data)
    df = df.dropna(inplace=True)

    #Data supply and raw amount to numeric 
    #df[['rawAmount','totalSupply']] = df[['rawAmount','totalSupply']].apply(pd.to_numeric)
    #drop null and duplicates 
    
    

    #Parse dates
    #df['time_created'] = pd.to_datetime(df['time_created'])  
    #df['date'] = df['time_created'].dt.date
    #df['time'] = df['time_created'].dt.time

    #Alpha numeric to the rest 
    #Make all column names lower case 

    df.to_csv("clean.csv", index=False)

    return data 

# Example usage
cleaned_df = transform(r"C:\Users\HP\Downloads\result.json")
