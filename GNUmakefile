# make 的实际入口：GNU make 优先读取 GNUmakefile。
# T01–T06 的 Makefile 已冻结，这里原样加载它；之后每个任务的新命令各放一个 mk/*.mk 文件。
include Makefile
include $(sort $(wildcard mk/*.mk))
