# Arrow IPC流式列批解码 · adc-024

Python3.9+，运行依赖lz4==4.3.3与zstandard。PyArrow21.0.0仅用于生成fixture和独立oracle；ipc包不导入PyArrow，也不调用任何现成IPC reader。FlatBuffers读取、Schema解释、消息状态、字典版本、布局校验、递归数组及消费credit都是本项目代码。只支持明确子集，不声称完整Arrow兼容。

```sh
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
make check PYTHON=.venv/bin/python
make bench PYTHON=.venv/bin/python
```

已经提交真实PyArrow生成的fixtures及JSON参照；正常运行只安装requirements.txt即可，重新生成用make fixtures。数据是原创合成数据。格式依据Apache Arrow Columnar Format1.5及官方Message.fbs/Schema.fbs字段定义，未复制Arrow/FlatBuffers reader源码。项目代码MIT；依赖保留各自许可。

支持little-endian MetadataVersion V5，现代continuation及旧式4字节消息前缀；消息边界关闭输入合法，显式EOS后不可再有字节。固定schema，signed int32/int64、bool、utf8/binary、递归List/Struct（深度32）、int32字典索引，字典替换及delta。压缩为非压缩、逐buffer LZ4_FRAME或逐buffer ZSTD；同一压缩消息内各buffer可压缩、可以-1原样保存，也可为空buffer。Union、Map、large offsets、view类型、文件footer和大端当前明确不支持；不能把ARROW1文件当stream。浮点类型也尚未支持。本文不把这些缺口伪装成已验收功能。

使用Decoder(max_message=16MiB,max_decoded=32MiB,credits=2)，feed(bytes-like)返回实际消费字节数，未消费后缀由调用者保留并重送。每个完整RecordBatch原子发布，poll按流顺序取Batch；拿到后仍占credit，release(batch)才释放credit并使batch的访问接口失效。释放后已经导出的普通Python值仍属消费者。feed空块可推动已经收齐的零body状态；finish只检查已消费输入，调用者必须先送完未消费后缀。错误是fail-stop，旧批次仍可读，后续feed拒绝；恢复新输入须新建Decoder。本接口单线程使用，不宣称并发安全。

columns包含Array视图，to_pydict仅为按需物化入口；Array持有body字节或解压所得bytes，使数组活跃期间其存储有效。字典Array绑定发布时字典对象，不查最新字典；delta当前用不可变连接视图，替换不改旧对象。Batch不能跨Decoder释放、不可重复释放。消费者若额外保存columns或子Array，Python对象仍安全持有原字节，但不再计入Decoder的credit；这是后续全生命周期预算研究的明确缺口。

压缩buffer解压走ipc/codec的有界路径：LZ4与ZSTD都先看8字节声明的未压缩长度，任何一次native解压都被限定在“该声明”之内（LZ4用max_length，ZSTD用max_output_size并先做帧头content-size核对），因此声明偏小、实际膨胀很大的帧会在达到声明上限后立即失败，而不是先展开整个buffer；实际输出长度必须等于声明，否则整批拒绝。帧必须恰好一帧且无尾部多余字节；截断帧、尾部附加数据、多帧、skippable帧（ZSTD）都判为无效。声明为零时不能仅凭帧头短路（ZSTD核验空帧确实为空，否则拒绝）。消息/解码上限作用于一个消息其所有buffers的“实际输出”之和，而非压缩后的存储字节，也不是整个Decoder/RSS总上限；逐buffer在解压前用剩余额度预检，故不会先形成超限输出再发现越界。旧批次的生命周期峰值不与本消息的max_decoded共用同一额度。

7个真实职责边界：framing拥有未完成字节及prefix/metadata/body状态；schema拥有固定字段树和字典编码语义；dictionary拥有当前不可变版本及delta连接；layout把节点/缓冲描述与类型树对齐并验证偏移、值和发布完整性；ownership管理body视图与压缩buffer的实际存储，codec是它有界的逐buffer解压原语（LZ4_FRAME与ZSTD）；arrays提供递归null/list/struct/字典值访问；stream持有发布队列和consumer leases。flatbuffer是共享有界元数据原语，非额外计数模块。依赖从stream到字段/字典/布局、布局到ownership/codec/arrays，底层不回写stream私有状态，无循环源码依赖。

当前没有列投影、跨流字典域、消费者子视图租约、全生命周期字节预算、增量有界解压（一次声明内只解一帧）、字典压平回收或大端兼容。不会在字节串中搜索“看似消息头”来从损坏body自动恢复。布局校验不等于完整FlatBuffers验证器，null_count与bitmap一致性及所有类型元数据语义需要后续强化；未测试的安全边界不能当通过。

基准分两类。`tools/benchmark.py`沿用固定fixtures/nested，100条相同stream，预热1轮、5轮完整decode及to_pydict取中位，另一次tracemalloc取峰值。`tools/bench_zstd.py`针对本题：PyArrow独立生成16批、每批4096行、4个变长字段（utf8、binary、list<list<int32>>两层嵌套、list<int32>）的同一逻辑数据，分别写成非压缩/LZ4/ZSTD；先与PyArrow oracle逐项核对值，再将解码器与“逐完整buffer一次性解压后构造相同输出”的直接参照比较。参照使用相同codec、相同输入字节、相同消费者保留计划（逐消息解压、构造、随后释放），并运行相同的值校验与to_pydict；预热后交错测量的5~7轮完整解码取中位，要求中位耗时与tracemalloc峰值都不高于参照。原生codec工作区不计入tracemalloc，另行从/proc/self/statm报告RSS；压缩输入暂存（持有的stream字节）单列计量，解压工作区与payload存储分开报告。不使用丢弃压缩列或提前失效旧批次来换取预算。
