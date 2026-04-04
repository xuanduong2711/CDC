from pymongo import MongoClient

class MongoDBConect:
    def __init__(self, uri: str, database: str):
        self.uri = uri
        self.database = database
        self.client = None
        self.db = None

    def connect(self):
        self.client = MongoClient(self.uri)
        self.db = self.client[self.database]
        print('----------------- MongoDB connected -------------')
        return self.client, self.db

    def close(self):
        if self.client:
            self.client.close()
            print('------------------MongoDB Close Connection--------------')

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()