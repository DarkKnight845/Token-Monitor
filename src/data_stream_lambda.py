import asyncio
import json
import base64
import boto3
from datetime import datetime, timezone

s3 = boto3.resource("s3")

bucket_name = 'data-epic-the-cloud-minners-v1'


def lambda_handler(event, context):
    for record in event['Records']:
        body_string = record['kinesis']['data']
        payload = base64.b64decode(body_string)
        de_serialize_payload = json.loads(payload)
        print("de_serialize_payload", de_serialize_payload, type(de_serialize_payload))
        result = dump_raw_data_to_s3(de_serialize_payload['contractAddress'], body_string)
        print("dump_response", result)


def dump_raw_data_to_s3(token_address: str, body_str: str):
    timestamp = datetime.now(tz=timezone.utc).strftime('%Y-%m-%d-%H-%M-%S-%f')
    s3_path = f"token/{timestamp}-{token_address}.json"
    response = s3.Bucket(bucket_name).put_object(Key=s3_path, Body=body_str)
    return {
        'success': True,
        'file_path': f"s3://{bucket_name}/{s3_path}",
        'response': response
    }


sample_record = {'Records': [{'kinesis': {'kinesisSchemaVersion': '1.0', 'partitionKey': 'contractAddress',
                                          'sequenceNumber': '49662436992411163223252635792917134685770980655917695026',
                                          'data': 'eyJuYW1lIjogIlBBVFJPTiBUb2tlbiIsICJzeW1ib2wiOiAiUEFUUk9OIiwgImRlY2ltYWxzIjogMTgsICJ0b3RhbFN1cHBseSI6IDEwMDAwMDAuMCwgInRva2VuVXJsIjogImh0dHBzOi8vYnNjc2Nhbi5jb20vdG9rZW4vMHg1NjE0ZWVkMzdGNWFDRjI1YjdhMWVDNkIyM2EwMEE0NjAyMThkNjhCIiwgImNvbnRyYWN0QWRkcmVzcyI6ICIweDU2MTRlZWQzN0Y1YUNGMjViN2ExZUM2QjIzYTAwQTQ2MDIxOGQ2OEIiLCAiY29udHJhY3RDcmVhdG9yIjogIjB4MzkzOUE2NzQ2ZEU3ZTMxNUY5Njk4MEE1MzU0QWNiNURCM0Q1QTU1OCIsICJnYXNQcmljZSI6IDMwMDAwMDAwMDAsICJibG9ja051bWJlciI6IDQ4NDIxODQ4LCAidHhIYXNoIjogIjAyNDMwNmNiZDFiMWExNGRhOTBlNjZmNzM0YjhjZDMyN2ZlZjg5NGExYjdjZWQ4MmQ5YTgxOGQ1MzFkZDU5YzkiLCAidGltZXN0YW1wIjogIjIwMjUtMDQtMTYgMjM6NTA6MDcgVVRDIn0=',
                                          'approximateArrivalTimestamp': 1744847410.35}, 'eventSource': 'aws:kinesis',
                              'eventVersion': '1.0',
                              'eventID': 'shardId-000000000003:49662436992411163223252635792917134685770980655917695026',
                              'eventName': 'aws:kinesis:record',
                              'invokeIdentityArn': 'arn:aws:iam::730335414832:role/service-role/bsc-kinesis-lambda-role-bzpzr1fe',
                              'awsRegion': 'eu-west-2',
                              'eventSourceARN': 'arn:aws:kinesis:eu-west-2:730335414832:stream/BSC-Data-Stream'}, {
                                 'kinesis': {'kinesisSchemaVersion': '1.0', 'partitionKey': 'contractAddress',
                                             'sequenceNumber': '49662436992411163223252635861759415483726046431264374834',
                                             'data': 'eyJuYW1lIjogIkRvZ2UgQUkgQWdlbnQiLCAic3ltYm9sIjogIkRPR0VBSSIsICJkZWNpbWFscyI6IDgsICJ0b3RhbFN1cHBseSI6IDEwMDAwMDAwMDAwLjAsICJ0b2tlblVybCI6ICJodHRwczovL2JzY3NjYW4uY29tL3Rva2VuLzB4NjQ3MDUxNzVDZDIwQTY4OTBCRTE0YmIwNjFkYkZFOEE2YzA0ODcyMiIsICJjb250cmFjdEFkZHJlc3MiOiAiMHg2NDcwNTE3NUNkMjBBNjg5MEJFMTRiYjA2MWRiRkU4QTZjMDQ4NzIyIiwgImNvbnRyYWN0Q3JlYXRvciI6ICIweDc3RTI4M0YxZDc1ODg2NEMwNUE4MGJiMDc0NzUxZDFlOTJmOGZlN2EiLCAiZ2FzUHJpY2UiOiAxMDAwMDAwMDAwLCAiYmxvY2tOdW1iZXIiOiA0ODQyMTg4NCwgInR4SGFzaCI6ICI3Nzg2M2RiYjYyNmU2NTg0Njg1MTA1NjUwMDkyNDU1YWExMzM2NWJiMGY2YTdmOGJhZTlmZTUzOTQ3OTFiMzY2IiwgInRpbWVzdGFtcCI6ICIyMDI1LTA0LTE2IDIzOjUxOjU1IFVUQyJ9',
                                             'approximateArrivalTimestamp': 1744847518.488},
                                 'eventSource': 'aws:kinesis', 'eventVersion': '1.0',
                                 'eventID': 'shardId-000000000003:49662436992411163223252635861759415483726046431264374834',
                                 'eventName': 'aws:kinesis:record',
                                 'invokeIdentityArn': 'arn:aws:iam::730335414832:role/service-role/bsc-kinesis-lambda-role-bzpzr1fe',
                                 'awsRegion': 'eu-west-2',
                                 'eventSourceARN': 'arn:aws:kinesis:eu-west-2:730335414832:stream/BSC-Data-Stream'}, {
                                 'kinesis': {'kinesisSchemaVersion': '1.0', 'partitionKey': 'contractAddress',
                                             'sequenceNumber': '49662436992411163223252635876666679765394040433833672754',
                                             'data': 'eyJuYW1lIjogIk5ldyBBbmNpZW50IEROQSBDbG9uZWQgV29sZiIsICJzeW1ib2wiOiAiUkVNVVMiLCAiZGVjaW1hbHMiOiAxOCwgInRvdGFsU3VwcGx5IjogNTgwMDAwMDAwMC4wLCAidG9rZW5VcmwiOiAiaHR0cHM6Ly9ic2NzY2FuLmNvbS90b2tlbi8weDFEZDVFZjkwYjQ0Qjc5OGE0QzM5NTdCMjcwQzA1ODNENzhBNkY2NTYiLCAiY29udHJhY3RBZGRyZXNzIjogIjB4MURkNUVmOTBiNDRCNzk4YTRDMzk1N0IyNzBDMDU4M0Q3OEE2RjY1NiIsICJjb250cmFjdENyZWF0b3IiOiAiMHhhM2UzZDg5N0YzMkUxMzRFYTBFQUIwOUExNjI3N0I3NzhCQmZBRmQ2IiwgImdhc1ByaWNlIjogMTAwMDAwMDAwMCwgImJsb2NrTnVtYmVyIjogNDg0MjE4OTIsICJ0eEhhc2giOiAiMjRjZDI4ZGM0NTE3OWI1OTg3YWQ2YWQ1OWZjYWNiYzliY2EwYTRlNDg0M2YwNGI3OGIyZDlmNGI0OWJjZjgxZCIsICJ0aW1lc3RhbXAiOiAiMjAyNS0wNC0xNiAyMzo1MjoxOSBVVEMifQ==',
                                             'approximateArrivalTimestamp': 1744847542.532},
                                 'eventSource': 'aws:kinesis', 'eventVersion': '1.0',
                                 'eventID': 'shardId-000000000003:49662436992411163223252635876666679765394040433833672754',
                                 'eventName': 'aws:kinesis:record',
                                 'invokeIdentityArn': 'arn:aws:iam::730335414832:role/service-role/bsc-kinesis-lambda-role-bzpzr1fe',
                                 'awsRegion': 'eu-west-2',
                                 'eventSourceARN': 'arn:aws:kinesis:eu-west-2:730335414832:stream/BSC-Data-Stream'}, {
                                 'kinesis': {'kinesisSchemaVersion': '1.0', 'partitionKey': 'contractAddress',
                                             'sequenceNumber': '49662436992411163223252635878235865479253829308760719410',
                                             'data': 'eyJuYW1lIjogInY0dGVzdDciLCAic3ltYm9sIjogInY0dGVzdDciLCAiZGVjaW1hbHMiOiAxOCwgInRvdGFsU3VwcGx5IjogMTAwMDAwLjAsICJ0b2tlblVybCI6ICJodHRwczovL2JzY3NjYW4uY29tL3Rva2VuLzB4NjEzQkEwNUQ0MDQ1MWMyNTdDOTcyRUY2OTc5OUREN2M3ODNlOGVjQSIsICJjb250cmFjdEFkZHJlc3MiOiAiMHg2MTNCQTA1RDQwNDUxYzI1N0M5NzJFRjY5Nzk5REQ3Yzc4M2U4ZWNBIiwgImNvbnRyYWN0Q3JlYXRvciI6ICIweGQ0N2FlNjU3NTVjMGNhZmYyMWM2MTYzRjE0QTdjOTFjNDlBMDVmY0IiLCAiZ2FzUHJpY2UiOiAxMDAwMDAwMDAwLCAiYmxvY2tOdW1iZXIiOiA0ODQyMTg5MiwgInR4SGFzaCI6ICJhMzcxZmQ2MjU4NWQ1MGZkMDQxNzAwZDAwMTk1MTljYTFmOTdkZWFjZTc4NTYyNGRlNDZmMWFiMGY5M2Y5NDI1IiwgInRpbWVzdGFtcCI6ICIyMDI1LTA0LTE2IDIzOjUyOjE5IFVUQyJ9',
                                             'approximateArrivalTimestamp': 1744847545.077},
                                 'eventSource': 'aws:kinesis', 'eventVersion': '1.0',
                                 'eventID': 'shardId-000000000003:49662436992411163223252635878235865479253829308760719410',
                                 'eventName': 'aws:kinesis:record',
                                 'invokeIdentityArn': 'arn:aws:iam::730335414832:role/service-role/bsc-kinesis-lambda-role-bzpzr1fe',
                                 'awsRegion': 'eu-west-2',
                                 'eventSourceARN': 'arn:aws:kinesis:eu-west-2:730335414832:stream/BSC-Data-Stream'}, {
                                 'kinesis': {'kinesisSchemaVersion': '1.0', 'partitionKey': 'contractAddress',
                                             'sequenceNumber': '49662436992411163223252636033833080944393922371867639858',
                                             'data': 'eyJuYW1lIjogIk1ycyBHbG9iZSIsICJzeW1ib2wiOiAiTUciLCAiZGVjaW1hbHMiOiAxOCwgInRvdGFsU3VwcGx5IjogMTAwMDAwMDAwLjAsICJ0b2tlblVybCI6ICJodHRwczovL2JzY3NjYW4uY29tL3Rva2VuLzB4NGU3ZmRFNDM5MjVGNGJCNEI0MzQ0OTdGNTcyQTJmMDc4NDYyZjZlOSIsICJjb250cmFjdEFkZHJlc3MiOiAiMHg0ZTdmZEU0MzkyNUY0YkI0QjQzNDQ5N0Y1NzJBMmYwNzg0NjJmNmU5IiwgImNvbnRyYWN0Q3JlYXRvciI6ICIweDkzMDRlQTdjMzEzYThjMjljZkMxNTc3RUVjZTcxOUQxZEFBRDYyQTIiLCAiZ2FzUHJpY2UiOiAxMDEwMDAwMDAwLCAiYmxvY2tOdW1iZXIiOiA0ODQyMTk3MCwgInR4SGFzaCI6ICI1ZDVhMTIyYjcxNmQ4MzhkODhkZmYwMTk1ZTBiYTM0MzI0NTAyYWU1ZjQ0NzAyMTAyZmY0NGM2OGQxNjM1MjM3IiwgInRpbWVzdGFtcCI6ICIyMDI1LTA0LTE2IDIzOjU2OjEzIFVUQyJ9',
                                             'approximateArrivalTimestamp': 1744847776.384},
                                 'eventSource': 'aws:kinesis', 'eventVersion': '1.0',
                                 'eventID': 'shardId-000000000003:49662436992411163223252636033833080944393922371867639858',
                                 'eventName': 'aws:kinesis:record',
                                 'invokeIdentityArn': 'arn:aws:iam::730335414832:role/service-role/bsc-kinesis-lambda-role-bzpzr1fe',
                                 'awsRegion': 'eu-west-2',
                                 'eventSourceARN': 'arn:aws:kinesis:eu-west-2:730335414832:stream/BSC-Data-Stream'}, {
                                 'kinesis': {'kinesisSchemaVersion': '1.0', 'partitionKey': 'contractAddress',
                                             'sequenceNumber': '49662436992411163223252636176482700881461336217957171250',
                                             'data': 'eyJuYW1lIjogIkJOQiBBSSBBZ2VudCIsICJzeW1ib2wiOiAiQk5CQUkiLCAiZGVjaW1hbHMiOiA4LCAidG90YWxTdXBwbHkiOiAxMDAwMDAwMDAwMC4wLCAidG9rZW5VcmwiOiAiaHR0cHM6Ly9ic2NzY2FuLmNvbS90b2tlbi8weDlEZUIxMTZFNkNDNDI1MDUyYTAzMzM3NWQ1NDQ4RmY2MDY3ZjNFOTUiLCAiY29udHJhY3RBZGRyZXNzIjogIjB4OURlQjExNkU2Q0M0MjUwNTJhMDMzMzc1ZDU0NDhGZjYwNjdmM0U5NSIsICJjb250cmFjdENyZWF0b3IiOiAiMHgyNkY1MWJhMjE4OTI2OTQ4MzZGMTdBMTU0MTI1ZmNlN2NiNWREOGMwIiwgImdhc1ByaWNlIjogMTAwMDAwMDAwMCwgImJsb2NrTnVtYmVyIjogNDg0MjIwNDMsICJ0eEhhc2giOiAiNTAwNzAzYjFjN2Y0MzU0ZGZlMDdlMzUyYWZhNjc2YWJhNGZhNjY5NTM5MjEwZTc5YmVhYTA2ZmI0ZmQwOTE3NiIsICJ0aW1lc3RhbXAiOiAiMjAyNS0wNC0xNiAyMzo1OTo1MiBVVEMifQ==',
                                             'approximateArrivalTimestamp': 1744847995.6}, 'eventSource': 'aws:kinesis',
                                 'eventVersion': '1.0',
                                 'eventID': 'shardId-000000000003:49662436992411163223252636176482700881461336217957171250',
                                 'eventName': 'aws:kinesis:record',
                                 'invokeIdentityArn': 'arn:aws:iam::730335414832:role/service-role/bsc-kinesis-lambda-role-bzpzr1fe',
                                 'awsRegion': 'eu-west-2',
                                 'eventSourceARN': 'arn:aws:kinesis:eu-west-2:730335414832:stream/BSC-Data-Stream'}, {
                                 'kinesis': {'kinesisSchemaVersion': '1.0', 'partitionKey': 'contractAddress',
                                             'sequenceNumber': '49662436992411163223252636185799892173231284229490343986',
                                             'data': 'eyJuYW1lIjogIkVMVklTIiwgInN5bWJvbCI6ICJFTFZJUyIsICJkZWNpbWFscyI6IDgsICJ0b3RhbFN1cHBseSI6IDEwMDAwMDAwMDAwLjAsICJ0b2tlblVybCI6ICJodHRwczovL2JzY3NjYW4uY29tL3Rva2VuLzB4OTk0ODdjMjI1MWE4NzZjOTM1ODkzQmQ1NEUxMEY2NjkxRTVGOGZjNyIsICJjb250cmFjdEFkZHJlc3MiOiAiMHg5OTQ4N2MyMjUxYTg3NmM5MzU4OTNCZDU0RTEwRjY2OTFFNUY4ZmM3IiwgImNvbnRyYWN0Q3JlYXRvciI6ICIweDlCMzg5QTYyRkI0YmRENDVCNWIwQzMzRUM5RjM0M2NjMEY3MjcyMDgiLCAiZ2FzUHJpY2UiOiAxMDAwMDAwMDAwLCAiYmxvY2tOdW1iZXIiOiA0ODQyMjA0OCwgInR4SGFzaCI6ICI5NGYyYTcyNDVhZmM2MWJjNTVlNmUxYjk3ZTU0MWJlYjI0NzVkOGI0YzBhMGM5MWVjM2ZiMDE1OTQ2N2YyZTBlIiwgInRpbWVzdGFtcCI6ICIyMDI1LTA0LTE3IDAwOjAwOjA3IFVUQyJ9',
                                             'approximateArrivalTimestamp': 1744848010.497},
                                 'eventSource': 'aws:kinesis', 'eventVersion': '1.0',
                                 'eventID': 'shardId-000000000003:49662436992411163223252636185799892173231284229490343986',
                                 'eventName': 'aws:kinesis:record',
                                 'invokeIdentityArn': 'arn:aws:iam::730335414832:role/service-role/bsc-kinesis-lambda-role-bzpzr1fe',
                                 'awsRegion': 'eu-west-2',
                                 'eventSourceARN': 'arn:aws:kinesis:eu-west-2:730335414832:stream/BSC-Data-Stream'}]}
if __name__ == "__main__":
    contract_address_ = "0xc73ABF7F2e9Ee98AB6488c19fD0ef16390bc75ee"
    lambda_handler(sample_record, '')
