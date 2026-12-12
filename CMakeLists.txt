# Copyright (C) 2026 Qore Technologies, s.r.o.
cmake_minimum_required(VERSION 3.21)

project(qore-amqp-module)

set(VERSION_MAJOR 1)
set(VERSION_MINOR 0)
set(VERSION_PATCH 0)

set(PROJECT_VERSION "${VERSION_MAJOR}.${VERSION_MINOR}.${VERSION_PATCH}")

if (${CMAKE_VERSION} VERSION_GREATER_EQUAL "3.12.0")
    cmake_policy(SET CMP0074 NEW)

    if (${CMAKE_VERSION} VERSION_GREATER_EQUAL "3.18.0")
        cmake_policy(SET CMP0053 NEW)
    endif()
endif()

cmake_policy(SET CMP0042 NEW)

if (UNIX AND NOT APPLE)
    set(LINUX TRUE)
endif()

set(QORE_DOXYGEN_MODULES DataProvider ConnectionProvider)
find_package(Qore 3.0 REQUIRED)

# Find Qpid Proton C++ library
# Try pkg-config first, then fall back to find_library
find_package(PkgConfig QUIET)
if(PKG_CONFIG_FOUND)
    pkg_check_modules(PROTON_CPP QUIET libqpid-proton-cpp)
endif()

if(NOT PROTON_CPP_FOUND)
    # Try CMake config mode (Proton installs ProtonCppConfig.cmake)
    find_package(ProtonCpp QUIET CONFIG)
    if(ProtonCpp_FOUND)
        set(PROTON_CPP_FOUND TRUE)
        if(TARGET Proton::cpp)
            set(PROTON_CPP_LIBRARIES Proton::cpp)
            get_target_property(PROTON_CPP_INCLUDE_DIRS Proton::cpp INTERFACE_INCLUDE_DIRECTORIES)
        endif()
    endif()
endif()

if(NOT PROTON_CPP_FOUND)
    # Manual fallback
    # On macOS, check MacPorts (/opt/local) and Homebrew (/usr/local, /opt/homebrew) paths
    set(_proton_search_paths /usr /usr/local)
    if(APPLE)
        list(APPEND _proton_search_paths /opt/local /opt/homebrew)
    endif()
    find_path(PROTON_CPP_INCLUDE_DIRS proton/container.hpp
        HINTS ${_proton_search_paths}
        PATH_SUFFIXES include)
    find_library(PROTON_CPP_LIBRARIES NAMES qpid-proton-cpp
        HINTS ${_proton_search_paths}
        PATH_SUFFIXES lib lib64)
    if(PROTON_CPP_INCLUDE_DIRS AND PROTON_CPP_LIBRARIES)
        set(PROTON_CPP_FOUND TRUE)
    endif()
endif()

if(NOT PROTON_CPP_FOUND)
    message(FATAL_ERROR "Could not find Qpid Proton C++ library. "
        "Install libqpid-proton-cpp-dev (Ubuntu) or qpid-proton-cpp-dev (Alpine).")
endif()

message(STATUS "Found Qpid Proton C++: ${PROTON_CPP_LIBRARIES}")
message(STATUS "Proton C++ include dirs: ${PROTON_CPP_INCLUDE_DIRS}")

# Ensure library directories from pkg-config are on the linker search path
if(PROTON_CPP_LIBRARY_DIRS)
    link_directories(${PROTON_CPP_LIBRARY_DIRS})
    message(STATUS "Proton C++ library dirs: ${PROTON_CPP_LIBRARY_DIRS}")
endif()

# Check for C++17
include(CheckCXXCompilerFlag)
CHECK_CXX_COMPILER_FLAG("-std=c++17" COMPILER_SUPPORTS_CXX17)
if(COMPILER_SUPPORTS_CXX17)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -std=c++17")
else()
    message(FATAL_ERROR "The compiler ${CMAKE_CXX_COMPILER} has no C++17 support. "
        "Please use a different C++ compiler.")
endif()

set(QPP_SRC
    src/QC_AmqpConnection.qpp
    src/QC_AmqpMessage.qpp
)

set(CPP_SRC
    src/amqp-module.cpp
    src/QoreAmqpConnection.cpp
    src/QoreAmqpMessage.cpp
    src/QoreAmqpHelper.cpp
)

qore_wrap_qpp_value(QPP_SOURCES METALIST QPP_META_SRC DOXLIST QPP_DOX ${QPP_SRC})

set(module_name "amqp")

set(QMOD
    qlib/AmqpUtil
    qlib/AmqpDataProvider
)

set(QORE_DOX_TMPL_SRC
    docs/mainpage.dox.tmpl
    docs/guide-amqp_connection_options.dox.tmpl
    docs/guide-amqp_exceptions.dox.tmpl
    docs/guide-amqparch.dox.tmpl
    docs/guide-amqpexamples.dox.tmpl
    docs/guide-amqphashdecls.dox.tmpl
    docs/guide-amqprelnotes.dox.tmpl
    docs/guide-amqptypemap.dox.tmpl
)

add_library(${module_name} MODULE ${CPP_SRC} ${QPP_SOURCES})

include_directories(${CMAKE_SOURCE_DIR}/src)
include_directories(${CMAKE_CURRENT_BINARY_DIR})
if(PROTON_CPP_INCLUDE_DIRS)
    include_directories(${PROTON_CPP_INCLUDE_DIRS})
endif()
target_include_directories(${module_name} PRIVATE $<BUILD_INTERFACE:${CMAKE_CURRENT_BINARY_DIR}>)

add_custom_target(QORE_INC_FILES DEPENDS ${QORE_INC_SRC})
add_dependencies(${module_name} QORE_INC_FILES)

if(PROTON_CPP_LIBRARY_DIRS)
    target_link_directories(${module_name} PRIVATE ${PROTON_CPP_LIBRARY_DIRS})
endif()
target_link_libraries(${module_name} ${PROTON_CPP_LIBRARIES} ${QORE_LIBRARY})

set(MODULE_DOX_INPUT ${CMAKE_CURRENT_BINARY_DIR}/mainpage.dox ${QPP_DOX})

if (DEFINED ENV{DOXYGEN_EXECUTABLE})
    set(DOXYGEN_EXECUTABLE $ENV{DOXYGEN_EXECUTABLE})
endif()

list(APPEND MODULE_DOX_INPUT
    ${CMAKE_CURRENT_BINARY_DIR}/guide-amqp_connection_options.dox
    ${CMAKE_CURRENT_BINARY_DIR}/guide-amqp_exceptions.dox
    ${CMAKE_CURRENT_BINARY_DIR}/guide-amqparch.dox
    ${CMAKE_CURRENT_BINARY_DIR}/guide-amqpexamples.dox
    ${CMAKE_CURRENT_BINARY_DIR}/guide-amqphashdecls.dox
    ${CMAKE_CURRENT_BINARY_DIR}/guide-amqprelnotes.dox
    ${CMAKE_CURRENT_BINARY_DIR}/guide-amqptypemap.dox
)
set(QORE_DOXYGEN_IMAGES
    "${CMAKE_SOURCE_DIR}/qlib/AmqpDataProvider/amqp-logo.svg"
)
qore_external_binary_module(${module_name} ${PROJECT_VERSION})

qore_dist(${PROJECT_VERSION})

qore_user_modules("${QMOD}")
qore_external_user_module("qlib/AmqpUtil" "")
qore_external_user_module("qlib/AmqpDataProvider" "AmqpUtil")

# Reconcile the installed i18n catalog root against the fragments these modules
# currently own.  Installing catalogs is otherwise additive: a fragment installed by
# an earlier generation of these sources survives every later install, is still
# discovered, and makes catalog composition fail as soon as the current generation
# describes the same app differently.
#
# This must come after every call above that installs catalogs, both because those
# calls record the fragment set and because install() rules run in declaration order,
# which is what publishes the manifest after the fragments it describes.  Removals are
# scoped to this project, so fragments Qore and other products install into the same
# shared catalog root are untouched.  Guarded because the helper arrived in Qore 2.3.
if (COMMAND qore_finalize_catalog_install)
    qore_finalize_catalog_install()
endif()

# install qpp metadata files
if (COMMAND qore_install_qpp_metadata)
    qore_install_qpp_metadata(${module_name} ${QPP_META_SRC})
else()
    install(FILES ${QPP_META_SRC}
            DESTINATION ${CMAKE_INSTALL_DATADIR}/qore/metadata)
endif()

qore_config_info()

if (DOXYGEN_FOUND)
    qore_wrap_dox(QORE_DOX_SRC ${QORE_DOX_TMPL_SRC})
    add_custom_target(QORE_MOD_DOX_FILES DEPENDS ${QORE_DOX_SRC})
    add_custom_target(AMQP_CHECK_DOX_INPUTS
        COMMAND ${CMAKE_COMMAND}
            "-DDOX_INPUTS=${MODULE_DOX_INPUT}"
            -P "${CMAKE_SOURCE_DIR}/cmake/CheckDoxInputs.cmake"
        COMMENT "Verifying Doxygen input files"
        VERBATIM
    )
    add_dependencies(AMQP_CHECK_DOX_INPUTS ${module_name} QORE_MOD_DOX_FILES)
    add_dependencies(docs-module QORE_MOD_DOX_FILES AMQP_CHECK_DOX_INPUTS)

    qore_binary_module_two_phase_docs(${module_name} "AmqpDataProvider;AmqpUtil")
    if (TARGET docs-module-final)
        add_dependencies(docs-module-final AMQP_CHECK_DOX_INPUTS)
    endif()
endif()
