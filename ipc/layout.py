import struct
from .flatbuffer import FormatError
from .arrays import Array
from .ownership import materialize

def _validate_leaf(a):
    """Validate the values an array owns directly, without building objects.

    Equivalent in accept/reject terms to calling ``a.value(i)`` for each row but
    cheaper: the value constructors build nested Python lists/dicts only to
    discard them.  Only UTF-8 decoding can fail here.  Numeric ranges are already
    guaranteed by the buffer-length checks, dictionary key ranges are checked by
    the caller, and list/struct children are validated by their own ``build``
    calls (their offsets are checked where they are laid out).  So this only has
    to touch a utf8 leaf's own slices.
    """
    if a.field.dictionary is not None or a.field.kind != 'utf8':
        return
    n=a.length
    data=bytes(a.buffers[1]);offs=struct.unpack_from('<'+'i'*(n+1),a.buffers[0])
    validity=a.validity
    if not len(validity):
        for i in range(n):data[offs[i]:offs[i+1]].decode('utf8')
    else:
        for i in range(n):
            if validity[i//8] & (1<<(i%8)):data[offs[i]:offs[i+1]].decode('utf8')

def decode(fields,record,body,dictionaries,max_decoded):
    nodes=tuple((record.u(p,'q'),record.u(p+8,'q')) for p in record.vector(1,16))
    ranges=tuple((record.u(p,'q'),record.u(p+8,'q')) for p in record.vector(2,16))
    bufs=materialize(body,ranges,record.table(3),max_decoded);ni=0;bi=0
    def getbuf():
        nonlocal bi
        if bi>=len(bufs):raise FormatError('missing buffer')
        b=bufs[bi];bi+=1;return b
    def build(f):
        nonlocal ni
        if ni>=len(nodes):raise FormatError('missing node')
        n,nulls=nodes[ni];ni+=1
        if n<0 or nulls<0 or nulls>n:raise FormatError('node counts')
        validity=getbuf()
        if nulls and len(validity)<(n+7)//8:raise FormatError('validity length')
        if len(validity) and len(validity)<(n+7)//8:raise FormatError('bitmap length')
        k='i32' if f.dictionary is not None else f.kind
        data=[];children=[]
        if k in ('i32','i64','bool'):
            b=getbuf();need=(n+7)//8 if k=='bool' else n*(4 if k=='i32' else 8)
            if len(b)<need:raise FormatError('values length')
            data=[b]
        elif k in ('utf8','binary','list'):
            b=getbuf()
            if len(b)<(n+1)*4:raise FormatError('offset length')
            offsets=struct.unpack_from('<'+'i'*(n+1),b)
            if offsets[0]<0 or offsets!=tuple(sorted(offsets)):raise FormatError('offset order')
            data=[b]
            if k=='list':children=[build(f.children[0])];end=len(children[0])
            else:data.append(getbuf());end=len(data[1])
            if offsets[-1]>end:raise FormatError('offset range')
        elif k=='struct':
            children=[build(c) for c in f.children]
            if any(len(c)!=n for c in children):raise FormatError('struct length')
        else:raise FormatError('unsupported layout')
        d=dictionaries.get(f.dictionary) if f.dictionary is not None else None
        a=Array(f,n,validity,tuple(data),tuple(children),d)
        # Validate logical values before publication, including UTF8 and dict keys.
        try:
            if f.dictionary is not None:
                for i in range(n):
                    if a.valid(i):
                        key=struct.unpack_from('<i',a.buffers[0],i*4)[0]
                        if d is None or key<0 or key>=len(d):raise FormatError('dictionary index')
            else:
                _validate_leaf(a)
        except (UnicodeError,struct.error) as e:raise FormatError('invalid value') from e
        return a
    arrays=tuple(build(f) for f in fields);length=record.scalar(0,'q')
    if any(len(a)!=length for a in arrays) or ni!=len(nodes) or bi!=len(bufs):raise FormatError('layout cardinality')
    return arrays
