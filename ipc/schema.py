from dataclasses import dataclass,replace
from .flatbuffer import FormatError
@dataclass(frozen=True)
class Field:
    name:str
    kind:str
    children:tuple=()
    dictionary:object=None

def field(t,depth=0):
    if depth>32:raise FormatError('type depth')
    tag=t.scalar(2,'B');typ=t.table(3)
    kinds={2:'int',4:'binary',5:'utf8',6:'bool',12:'list',13:'struct'}
    if tag not in kinds:raise FormatError('unsupported type '+str(tag))
    k=kinds[tag]
    if k=='int':
        width=typ.scalar(0,'i');signed=typ.scalar(1,'?')
        if width not in (32,64) or not signed:raise FormatError('integer type')
        k='i'+str(width)
    children=tuple(field(c,depth+1) for c in t.tables(5))
    if (k=='list' and len(children)!=1) or (k not in ('list','struct') and children):raise FormatError('children')
    d=t.table(4);did=None
    if d:
        index=d.table(1)
        if index and (index.scalar(0,'i')!=32 or not index.scalar(1,'?')):raise FormatError('dictionary indices')
        did=d.scalar(0,'q')
    return Field(t.string(0),k,children,did)

def parse(t):
    if t.scalar(0,'h')!=0:raise FormatError('big endian unsupported')
    return tuple(field(f) for f in t.tables(1))

def dictionary_types(fields):
    out={}
    def visit(f):
        if f.dictionary is not None:
            value=replace(f,dictionary=None)
            if f.dictionary in out and out[f.dictionary]!=value:raise FormatError('dictionary type conflict')
            out[f.dictionary]=value
        for c in f.children:visit(c)
    for f in fields:visit(f)
    return out
