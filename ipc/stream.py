"""Incremental input, complete-batch atomic publication and explicit consumer credit."""
from dataclasses import dataclass
from .flatbuffer import Table,FormatError
from .framing import Framer
from .schema import parse,dictionary_types
from .dictionary import Dictionaries
from .layout import decode
@dataclass
class Batch:
    columns:tuple
    revisions:dict
    released:bool=False
    def to_pydict(self):
        if self.released:raise RuntimeError('released')
        return {a.field.name:a.to_pylist() for a in self.columns}
class Decoder:
    def __init__(self,max_message=16*1024*1024,max_decoded=32*1024*1024,credits=2):
        if min(max_message,max_decoded,credits)<=0:raise ValueError('positive limits')
        self.framer=Framer(max_message);self.max_decoded=max_decoded;self.credits=credits
        self.fields=None;self.types={};self.dictionaries=Dictionaries();self.queue=[];self.active={};self.error=None
    def feed(self,data):
        if self.error:raise FormatError('decoder failed: '+self.error)
        v=memoryview(data);used=0
        try:
            while used<len(v) or self.framer.ready():
                if self.framer.ended:
                    if used<len(v):raise FormatError('bytes after EOS')
                    break
                if len(self.active)>=self.credits:break
                if not self.framer.ready():
                    used+=self.framer.append(v[used:])
                    if not self.framer.ready():break
                message=self.framer.advance()
                if message:self.process(*message)
            return used
        except Exception as e:
            self.error=str(e);raise
    def process(self,meta,body):
        t=Table(meta);kind=t.scalar(1,'B');header=t.table(2)
        if kind==1:
            if self.fields is not None or body:raise FormatError('schema order')
            fields=parse(header);types=dictionary_types(fields);self.fields=fields;self.types=types
        elif kind in (2,3):
            if self.fields is None:raise FormatError('schema missing')
            if kind==2:
                key=header.scalar(0,'q')
                if key not in self.types:raise FormatError('unknown dictionary')
                arrays=decode((self.types[key],),header.table(1),body,self.dictionaries.current,self.max_decoded)
                self.dictionaries.install(key,arrays[0],header.scalar(2,'?'))
            else:
                arrays=decode(self.fields,header,body,self.dictionaries.current,self.max_decoded)
                batch=Batch(arrays,dict(self.dictionaries.revisions));self.active[id(batch)]=batch;self.queue.append(batch)
        else:raise FormatError('unsupported message')
    def poll(self):return self.queue.pop(0) if self.queue else None
    def release(self,batch):
        if id(batch) not in self.active or self.active[id(batch)] is not batch:raise ValueError('unknown lease')
        del self.active[id(batch)];batch.released=True;batch.columns=()
    def finish(self):
        if self.error:raise FormatError('decoder failed')
        self.framer.finish()
