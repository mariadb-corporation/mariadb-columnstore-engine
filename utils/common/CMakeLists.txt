include_directories(${ENGINE_COMMON_INCLUDES})

# ########## next target ###############

set(common_LIB_SRCS
    fixedallocator.cpp
    poolallocator.cpp
    cgroupconfigurator.cpp
    MonitorProcMem.cpp
    nullvaluemanip.cpp
    processuser.cpp
    threadnaming.cpp
    utils_utf8.cpp
    statistics.cpp
    string_prefixes.cpp
)

columnstore_library(common ${common_LIB_SRCS})
columnstore_link(common boost_filesystem boost_program_options configcpp loggingcpp messageqcpp)
