from .arrays import Concat
from .flatbuffer import FormatError
class Dictionaries:
    def __init__(self):self.current={};self.revisions={}
    def install(self,key,array,delta):
        if delta and key not in self.current:raise FormatError('delta without base')
        value=Concat((self.current[key],array)) if delta else array
        self.current={**self.current,key:value};self.revisions[key]=self.revisions.get(key,0)+1
