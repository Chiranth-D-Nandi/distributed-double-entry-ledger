# LedgerPulse JFR Profiling & Virtual Thread Pinning Report

- **Generated:** 2026-12-06T17:54:29Z
- **Workload:** 16 concurrent Virtual-Thread-backed HTTP clients driving `SHARDED_MICROBATCH` against a 16-shard hot account for 10s
- **JVM Flags:** `-Xms1g -Xmx2g -Djdk.tracePinnedThreads=full`
- **Recording File:** `benchmarks/results/ledgerpulse.jfr`
- **Virtual Thread Pinning Occurrences (`-Djdk.tracePinnedThreads=full`):** 0

## `jfr summary` Output

```text
Version: 2.1
 Chunks: 1
 Start: 2026-12-06 17:53:26 (UTC)
 Duration: 62 s

 Event Type                                                       Count  Size (bytes) 
======================================================================================
 jdk.GCPhaseParallel                                              11412        248955
 jdk.JavaExceptionThrow                                            3502        231956
 jdk.NativeMethodSample                                            2253         24028
 jdk.ObjectAllocationSample                                        1725         24668
 jdk.ModuleExport                                                  1478         16105
 jdk.ThreadPark                                                     951         33088
 jdk.ActiveSetting                                                  776         19694
 jdk.PromoteObjectInNewPLAB                                         741         11905
 jdk.ThreadSleep                                                    677         11799
 jdk.SocketRead                                                     601         24424
 jdk.ExecutionSample                                                582          6216
 jdk.Deoptimization                                                 493         11470
 jdk.BooleanFlag                                                    489         14521
 jdk.Checkpoint                                                     436       3767080
 jdk.SystemProcess                                                  379         23166
 jdk.JavaErrorThrow                                                 185          8672
 jdk.ModuleRequire                                                  163          1630
 jdk.LongFlag                                                       137          4260
 jdk.NativeLibrary                                                  112          6964
 jdk.ThreadCPULoad                                                   99          1553
 jdk.UnsignedLongFlag                                                93          3051
 jdk.DeprecatedInvocation                                            90          1788
 jdk.TenuringDistribution                                            90           868
 jdk.ExecuteVMOperation                                              88          1252
 jdk.ThreadStart                                                     84           934
 jdk.InitialEnvironmentVariable                                      77          6146
 jdk.Compilation                                                     72          1948
 jdk.ThreadAllocationStatistics                                      66           664
 jdk.ThreadEnd                                                       55           474
 jdk.CPULoad                                                         51           950
 jdk.ClassLoadingStatistics                                          51           491
 jdk.CompilerStatistics                                              51          1510
 jdk.ExceptionStatistics                                             51           491
 jdk.JavaThreadStatistics                                            51           542
 jdk.ResidentSetSize                                                 51           846
 jdk.UnsignedIntFlag                                                 48          1534
 jdk.GCPhasePauseLevel1                                              45          1695
 jdk.InitialSecurityProperty                                         44          2132
 jdk.IntFlag                                                         43          1478
 jdk.GCPhasePauseLevel2                                              39          1221
 jdk.GCReferenceStatistics                                           36           336
 jdk.MetaspaceChunkFreeListSummary                                   36           612
 jdk.FileRead                                                        32           620
 jdk.StringFlag                                                      32           989
 jdk.PromoteObjectOutsidePLAB                                        25           368
 jdk.CompilerQueueUtilization                                        20           394
 jdk.G1HeapSummary                                                   18           433
 jdk.GCHeapSummary                                                   18           666
 jdk.GCPhaseConcurrent                                               18           781
 jdk.MetaspaceSummary                                                18           896
 jdk.OldObjectSample                                                 18           555
 jdk.SafepointBegin                                                  18           211
 jdk.DoubleFlag                                                      16           629
 jdk.InitialSystemProperty                                           16          2810
 jdk.CompilationFailure                                              15           605
 jdk.NetworkUtilization                                              13           160
 jdk.G1MMU                                                           12           144
 jdk.GCCPUTime                                                       12           180
 jdk.GCPhaseConcurrentLevel1                                         12           420
 jdk.GCPhasePause                                                    12           276
 jdk.DirectBufferStatistics                                          10           185
 jdk.GarbageCollection                                                9           171
 jdk.JavaMonitorWait                                                  9           230
 jdk.ClassLoaderStatistics                                            8           204
 jdk.MetaspaceGCThreshold                                             8           120
 jdk.MetaspaceAllocationFailure                                       7            93
 jdk.CodeCacheStatistics                                              6           183
 jdk.EvacuationInformation                                            6           154
 jdk.G1AdaptiveIHOP                                                   6           243
 jdk.G1BasicIHOP                                                      6           226
 jdk.G1EvacuationOldStatistics                                        6           187
 jdk.G1EvacuationYoungStatistics                                      6           241
 jdk.G1GarbageCollection                                              6            66
 jdk.GCHeapMemoryPoolUsage                                            6           221
 jdk.NativeLibraryLoad                                                6           359
 jdk.YoungGarbageCollection                                           6            66
 jdk.FinalizerStatistics                                              5            83
 jdk.StringTableStatistics                                            5           189
 jdk.SymbolTableStatistics                                            5           189
 jdk.ThreadContextSwitchRate                                          5            54
 jdk.OldGarbageCollection                                             3            30
 jdk.SocketWrite                                                      3           118
 io.lettuce.core.event.connection.JfrConnectEvent                     2            44
 io.lettuce.core.event.connection.JfrConnectedEvent                   2           179
 io.lettuce.core.event.connection.JfrConnectionActivatedEvent         2           120
 io.lettuce.core.event.connection.JfrConnectionCreatedEvent           2            78
 jdk.GCConfiguration                                                  2            49
 jdk.GCHeapMemoryUsage                                                2            42
 jdk.JavaMonitorStatistics                                            2            15
 jdk.Metadata                                                         2        222568
 jdk.PhysicalMemory                                                   2            33
 jdk.SwapSpace                                                        2            35
 jdk.ActiveRecording                                                  1           117
 jdk.CPUInformation                                                   1          1514
 jdk.CPUTimeStampCounter                                              1            16
 jdk.CodeCacheConfiguration                                           1            43
 jdk.CompilerConfiguration                                            1            10
 jdk.FileWrite                                                        1            16
 jdk.GCHeapConfiguration                                              1            26
 jdk.GCSurvivorConfiguration                                          1             9
 jdk.GCTLABConfiguration                                              1            11
 jdk.JVMInformation                                                   1           492
 jdk.JavaMonitorEnter                                                 1            20
 jdk.OSInformation                                                    1           115
 jdk.VirtualizationInformation                                        1            20
 jdk.YoungGenerationConfiguration                                     1            16
 jdk.AllocationRequiringGC                                            0             0
 jdk.BooleanFlagChanged                                               0             0
 jdk.CPUTimeSample                                                    0             0
 jdk.CPUTimeSamplesLost                                               0             0
 jdk.ClassDefine                                                      0             0
 jdk.ClassLoad                                                        0             0
 jdk.ClassRedefinition                                                0             0
 jdk.ClassUnload                                                      0             0
 jdk.CodeCacheFull                                                    0             0
 jdk.CompilerInlining                                                 0             0
 jdk.CompilerPhase                                                    0             0
 jdk.ConcurrentModeFailure                                            0             0
 jdk.ContainerCPUThrottling                                           0             0
 jdk.ContainerCPUUsage                                                0             0
 jdk.ContainerConfiguration                                           0             0
 jdk.ContainerIOUsage                                                 0             0
 jdk.ContainerMemoryUsage                                             0             0
 jdk.ContinuationFreeze                                               0             0
 jdk.ContinuationFreezeFast                                           0             0
 jdk.ContinuationFreezeSlow                                           0             0
 jdk.ContinuationThaw                                                 0             0
 jdk.ContinuationThawFast                                             0             0
 jdk.ContinuationThawSlow                                             0             0
 jdk.DataLoss                                                         0             0
 jdk.Deserialization                                                  0             0
 jdk.DoubleFlagChanged                                                0             0
 jdk.DumpReason                                                       0             0
 jdk.EvacuationFailed                                                 0             0
 jdk.FileForce                                                        0             0
 jdk.Flush                                                            0             0
 jdk.G1HeapRegionInformation                                          0             0
 jdk.G1HeapRegionTypeChange                                           0             0
 jdk.GCPhaseConcurrentLevel2                                          0             0
 jdk.GCPhasePauseLevel3                                               0             0
 jdk.GCPhasePauseLevel4                                               0             0
 jdk.HeapDump                                                         0             0
 jdk.IntFlagChanged                                                   0             0
 jdk.JITRestart                                                       0             0
 jdk.JavaAgent                                                        0             0
 jdk.JavaMonitorDeflate                                               0             0
 jdk.JavaMonitorInflate                                               0             0
 jdk.JavaMonitorNotify                                                0             0
 jdk.LongFlagChanged                                                  0             0
 jdk.MetaspaceOOM                                                     0             0
 jdk.MethodTiming                                                     0             0
 jdk.MethodTrace                                                      0             0
 jdk.NativeAgent                                                      0             0
 jdk.NativeLibraryUnload                                              0             0
 jdk.NativeMemoryUsage                                                0             0
 jdk.NativeMemoryUsageTotal                                           0             0
 jdk.ObjectAllocationInNewTLAB                                        0             0
 jdk.ObjectAllocationOutsideTLAB                                      0             0
 jdk.ObjectCount                                                      0             0
 jdk.ObjectCountAfterGC                                               0             0
 jdk.PSHeapSummary                                                    0             0
 jdk.ParallelOldGarbageCollection                                     0             0
 jdk.ProcessStart                                                     0             0
 jdk.PromotionFailed                                                  0             0
 jdk.RedefineClasses                                                  0             0
 jdk.ReservedStackActivation                                          0             0
 jdk.RetransformClasses                                               0             0
 jdk.SafepointEnd                                                     0             0
 jdk.SafepointLatency                                                 0             0
 jdk.SafepointStateSynchronization                                    0             0
 jdk.SecurityPropertyModification                                     0             0
 jdk.SecurityProviderService                                          0             0
 jdk.SerializationMisdeclaration                                      0             0
 jdk.ShenandoahEvacuationInformation                                  0             0
 jdk.ShenandoahHeapRegionInformation                                  0             0
 jdk.ShenandoahHeapRegionStateChange                                  0             0
 jdk.Shutdown                                                         0             0
 jdk.StringFlagChanged                                                0             0
 jdk.SyncOnValueBasedClass                                            0             0
 jdk.SystemGC                                                         0             0
 jdk.TLSHandshake                                                     0             0
 jdk.ThreadDump                                                       0             0
 jdk.UnsignedIntFlagChanged                                           0             0
 jdk.UnsignedLongFlagChanged                                          0             0
 jdk.VirtualThreadEnd                                                 0             0
 jdk.VirtualThreadPinned                                              0             0
 jdk.VirtualThreadStart                                               0             0
 jdk.VirtualThreadSubmitFailed                                        0             0
 jdk.X509Certificate                                                  0             0
 jdk.X509Validation                                                   0             0
 jdk.ZAllocationStall                                                 0             0
 jdk.ZOldGarbageCollection                                            0             0
 jdk.ZPageAllocation                                                  0             0
 jdk.ZRelocationSet                                                   0             0
 jdk.ZRelocationSetGroup                                              0             0
 jdk.ZStatisticsCounter                                               0             0
 jdk.ZStatisticsSampler                                               0             0
 jdk.ZThreadPhase                                                     0             0
 jdk.ZUncommit                                                        0             0
 jdk.ZYoungGarbageCollection                                          0             0
```

## `jdk.VirtualThreadPinned` Events

```text
No jdk.VirtualThreadPinned events recorded.
```
