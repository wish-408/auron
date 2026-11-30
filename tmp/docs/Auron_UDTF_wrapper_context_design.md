# Auron UDTF Wrapper Context 设计

## 1. 设计意图

目前 Auron 的 native 引擎里已经有两条 UDF 回调链路：

```text
scalar UDF
  -> PhysicalUDFWrapperExprNode
  -> UDFWrapperExpr
  -> JniBridge.getAuronUDFWrapperContext(ByteBuffer)
  -> AuronUDFWrapperContext.eval(inputPtr, outputPtr)
```

以及一条 Spark 专用的 UDTF 链路：

```text
GenerateExecNode
  -> GenerateFunction.Udtf
  -> SparkUDTFWrapper
  -> JNI 直接构造 SparkUDTFWrapperContext
  -> evalStart / evalLoop / terminateLoop
```

第二条链路目前把 Spark 的 context 类型硬编码在 Rust 侧。长期看，这会让 Flink 需要在 Rust 里再做一套引擎分支，导致 Spark、Flink 各自维护一个 wrapper，后续每新增一个引擎都要重复改 Rust。

本方案的目标是把 UDTF 链路改成与 scalar UDF 链路对称的通用架构：

```text
GenerateExecNode
  -> AuronUDTFWrapper
  -> JniBridge.getAuronUDTFWrapperContext(ByteBuffer)
  -> AuronUDTFWrapperContext
       ├── SparkUDTFWrapperContext
       └── FlinkUDTFWrapperContext
```

这样 Rust 侧只知道“这是一个 UDTF context”，不知道也不关心它属于 Spark 还是 Flink；引擎差异全部下沉到 Java 侧的 `AuronAdaptor` 实现中。

---

## 2. 目标架构

### 2.1 Rust 侧

Rust 侧保留一个通用的 UDTF wrapper，命名为：

```text
AuronUDTFWrapper
```

它只负责：

1. 解析 `GenerateExecNode` 里的 `serialized` bytes；
2. 通过 JNI 调用 `JniBridge.getAuronUDTFWrapperContext(serialized)`；
3. 按统一 ABI 依次调用：
   - `evalStart(inputPtr)`
   - `evalLoop(outputPtr) -> int`
   - `terminateLoop(outputPtr)`
4. 导入/导出 Arrow 数组；
5. 把 `rowid + element` 的结果结构展开成多个输出列。

Rust 不做 Spark / Flink 分发，也不解析 serialized payload 的内部格式。

### 2.2 Java 侧

Java 侧新增通用接口：

```java
public interface AuronUDTFWrapperContext {
    void evalStart(long inputPtr);

    int evalLoop(long outputPtr);

    void terminateLoop(long outputPtr);
}
```

接口只暴露 Arrow FFI 级别的生命周期，不暴露 Spark 或 Flink 的类型系统。

`JniBridge` 增加一个与现有 scalar UDF 对称的方法：

```java
public static AuronUDTFWrapperContext getAuronUDTFWrapperContext(ByteBuffer udtfSerialized)
```

`AuronAdaptor` 增加抽象方法：

```java
public abstract AuronUDTFWrapperContext getAuronUDTFWrapperContext(ByteBuffer udtfSerialized);
```

Spark 和 Flink 分别实现：

```text
SparkAuronAdaptor
  -> SparkUDTFWrapperContext

FlinkAuronAdaptor
  -> FlinkUDTFWrapperContext
```

---

## 3. 统一 ABI 契约

UDTF 的输入输出仍然沿用 Spark 现有链路的 Arrow FFI 约定，不引入新的数据格式。

### 3.1 输入

Rust 在 `evalStart` 中把参数 batch 导出成一个 Arrow StructArray，然后传给 Java：

```text
inputPtr -> ArrowArray
```

Java 侧 context 负责导入这个 ArrowArray，并把它转换成引擎内部的行表示。

### 3.2 输出

Java 侧每次 `evalLoop` 输出一个 Arrow StructArray，结构固定为：

```text
rowid INT
element ROW<f0, f1, ...>
```

`rowid` 表示该输出行对应的输入行下标；`element` 是 UDTF 本身产生的多列结果。

Rust 侧通用 wrapper 负责把 `element` 中的字段展开成多个顶层输出列，交给 `GenerateExec`。

### 3.3 生命周期

```java
void evalStart(long inputPtr)
```

- 接收一个输入 batch；
- 初始化当前输入行游标；
- 不要求一次输出全部结果。

```java
int evalLoop(long outputPtr)
```

- 输出下一批生成结果；
- 返回当前已消费到的输入行下标；
- 允许一次输入行产生 0..N 行输出。

```java
void terminateLoop(long outputPtr)
```

- 处理所有输入行结束后需要补发的结果；
- 若没有，则导出空 ArrowArray。

---

## 4. 预期改动代码

### 4.1 Rust 侧

#### 4.1.1 新增通用 wrapper

新增文件：

```text
native-engine/datafusion-ext-plans/src/generate/auron_udtf_wrapper.rs
```

或等价地命名为：

```text
native-engine/datafusion-ext-plans/src/generate/udtf_wrapper.rs
```

建议类名为：

```rust
pub struct AuronUDTFWrapper
```

职责：

- 持有 `serialized: Vec<u8>`
- 持有 `return_schema: SchemaRef`
- 持有 `children: Vec<PhysicalExprRef>`
- 通过 `JniBridge.getAuronUDTFWrapperContext` 获取 Java context
- 实现 `Generator` trait

#### 4.1.2 修改工厂函数

修改：

```text
native-engine/datafusion-ext-plans/src/generate/mod.rs
```

将：

```rust
create_udtf_generator()
```

改为返回 `AuronUDTFWrapper`，而不是 `SparkUDTFWrapper`。

Spark 的既有逻辑不动，只是不再在工厂函数里直接绑定 Spark context。

#### 4.1.3 修改 planner

修改：

```text
native-engine/auron-planner/src/planner.rs
```

`GenerateFunction::Udtf` 分支继续调用 `create_udtf_generator()`，但不再感知具体引擎。

如果 serialized bytes 需要携带额外元信息，也应保持为 opaque bytes，由 Java adaptor 解释。

#### 4.1.4 JNI bridge

修改：

```text
native-engine/auron-jni-bridge/src/jni_bridge.rs
```

新增对：

```text
org/apache/auron/jni/JniBridge.getAuronUDTFWrapperContext
```

的绑定，使 Rust 可以通过静态方法拿到通用 context 对象。

不再需要为 Spark 或 Flink 分别写死不同的 context 类名。

#### 4.1.5 `GenerateExec`

不需要改。

```text
native-engine/datafusion-ext-plans/src/generate_exec.rs
```

继续复用现有 `Generator` trait，只依赖通用接口。

---

### 4.2 Java 侧

#### 4.2.1 新增通用接口

新增：

```text
auron-core/src/main/java/org/apache/auron/functions/AuronUDTFWrapperContext.java
```

或放在 JNI 侧：

```text
auron-core/src/main/java/org/apache/auron/jni/AuronUDTFWrapperContext.java
```

推荐放在 `org.apache.auron.functions`，与现有 `AuronUDFWrapperContext` 对齐。

#### 4.2.2 `JniBridge`

修改：

```text
auron-core/src/main/java/org/apache/auron/jni/JniBridge.java
```

新增：

```java
public static AuronUDTFWrapperContext getAuronUDTFWrapperContext(ByteBuffer udtfSerialized)
```

#### 4.2.3 `AuronAdaptor`

修改：

```text
auron-core/src/main/java/org/apache/auron/jni/AuronAdaptor.java
```

新增抽象方法：

```java
public abstract AuronUDTFWrapperContext getAuronUDTFWrapperContext(ByteBuffer udtfSerialized);
```

#### 4.2.4 Spark 侧

修改：

```text
spark-extension/src/main/scala/org/apache/spark/sql/auron/SparkUDTFWrapperContext.scala
```

让它实现通用接口：

```scala
class SparkUDTFWrapperContext(serialized: ByteBuffer)
    extends AuronUDTFWrapperContext
```

同时修改：

```text
spark-extension/src/main/java/org/apache/auron/jni/SparkAuronAdaptor.java
```

实现：

```java
public AuronUDTFWrapperContext getAuronUDTFWrapperContext(ByteBuffer serialized)
```

返回现有的 `SparkUDTFWrapperContext`。

#### 4.2.5 Flink 侧

新增：

```text
auron-flink-extension/auron-flink-runtime/src/main/java/org/apache/auron/flink/table/function/FlinkUDTFWrapperContext.java
```

它实现 `AuronUDTFWrapperContext`，并负责：

1. 解析 Flink 自己的 UDTF payload；
2. 管理 Flink `TableFunction` 的生命周期；
3. 把 Flink `RowData` 转换成 Arrow；
4. 输出 `rowid + element`；
5. 保证输出列顺序与 native plan 中的 `generator_output` 一致。

修改：

```text
auron-flink-extension/auron-flink-runtime/src/main/java/org/apache/auron/jni/FlinkAuronAdaptor.java
```

实现：

```java
public AuronUDTFWrapperContext getAuronUDTFWrapperContext(ByteBuffer serialized)
```

返回 `FlinkUDTFWrapperContext`。

---

## 5. 与 scalar UDF 链路的关系

改造后，两条链路是对称的：

```text
scalar UDF
  -> UDFWrapperExpr
  -> JniBridge.getAuronUDFWrapperContext
  -> AuronUDFWrapperContext.eval

UDTF
  -> AuronUDTFWrapper
  -> JniBridge.getAuronUDTFWrapperContext
  -> AuronUDTFWrapperContext.evalStart / evalLoop / terminateLoop
```

区别在于：

- scalar UDF 是 `PhysicalExpr`，输入行数与输出行数一致；
- UDTF 是 `Generator`，一行输入可能产生 0..N 行输出；
- scalar UDF 输出是单列；
- UDTF 输出天然是多列，并通过 `GenerateExec` 展开。

因此二者不能共用同一个 wrapper，但可以共用同一套“Rust 通用 wrapper + Java 引擎 adaptor 分发”的架构风格。

---

## 6. 为什么不在 Rust 里做引擎分发

不建议在 Rust 里写：

```rust
match engine {
    Spark => SparkUDTFWrapper,
    Flink => FlinkUDTFWrapper,
}
```

原因：

1. Rust 不需要知道引擎细节，serialized bytes 本身就是 opaque payload；
2. 引擎差异本质上是 Java 侧 context 构造方式的差异；
3. 一旦 Rust 侧出现 Spark / Flink 分支，后续每新增引擎都要改 Rust；
4. `GenerateExec` 已经是引擎无关的，wrapper 也应保持引擎无关；
5. 与现有 scalar UDF 链路的架构保持一致，代码结构更清晰。

---

## 7. 兼容性与迁移步骤

建议按以下顺序落地：

1. 新增 `AuronUDTFWrapperContext` 接口。
2. `JniBridge` 与 `AuronAdaptor` 增加通用工厂方法。
3. Rust 侧新增 `AuronUDTFWrapper`，先不删除 Spark 专用 wrapper。
4. `create_udtf_generator()` 先切到通用 wrapper。
5. Spark adaptor 返回现有 `SparkUDTFWrapperContext`，并让它实现通用接口。
6. Flink adaptor 返回新的 `FlinkUDTFWrapperContext`。
7. 确认 Spark 现有 UDTF 行为不变。
8. 再启用 Flink 的 native UDTF 执行。

这样做的优点是：

- Spark 可以渐进迁移；
- Flink 不需要复制 Spark wrapper；
- Rust 侧只有一条通用 UDTF 路径；
- 未来新增引擎时，只改 Java adaptor，不改 Rust。

---

## 8. 测试建议

### 8.1 Java 侧

- `SparkUDTFWrapperContext` 实现通用接口后，现有 Spark UDTF 用例应全部保持通过。
- `FlinkUDTFWrapperContext` 需要单测：
  - 输入 ArrowArray 导入
  - 输出 `rowid + element` 导出
  - 输出列顺序与 `return_schema` 一致
  - 0 行、1 行、多行输出的边界情况

### 8.2 Rust 侧

- `AuronUDTFWrapper` 需要验证：
  - serialized bytes 透传
  - `evalStart / evalLoop / terminateLoop` 调用顺序
  - Arrow FFI 导入导出
  - `element` 展开为多列

### 8.3 端到端

- Spark：保留现有 UDTF 集成测试；
- Flink：新增一个最小 `LATERAL TABLE(...)` 或 synthetic `group_udtf` 用例，验证 native `GenerateExec` 能正确触发 `FlinkUDTFWrapperContext`。

---

## 9. 结论

长期架构上，UDTF 不应像现在这样在 Rust 里硬编码 Spark context。更合适的做法是：

```text
Rust 保留一个通用 AuronUDTFWrapper
Java 通过 AuronAdaptor 分发到 Spark / Flink 的具体 context
```

这与 scalar UDF 的现有架构一致，也能让 `GenerateExec` 继续保持引擎无关。
