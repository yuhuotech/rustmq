cmake_minimum_required(VERSION 3.20)
project(rustmq_compat_cpp LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(PkgConfig REQUIRED)
pkg_check_modules(RABBITMQ REQUIRED IMPORTED_TARGET librabbitmq)
pkg_check_modules(PROTON libqpid-proton-proactor libqpid-proton-core)
if(PROTON_FOUND)
    # Ubuntu's libqpid-proton11-dev .pc file sets prefix=${pcfiledir}/../.. under multiarch
    # pkgconfig, which expands to non-existent /usr/lib/include and breaks IMPORTED_TARGET.
    set(PROTON_VALID_INCLUDE_DIRS "")
    foreach(_dir IN LISTS PROTON_INCLUDE_DIRS)
        if(EXISTS "${_dir}")
            list(APPEND PROTON_VALID_INCLUDE_DIRS "${_dir}")
        endif()
    endforeach()
    find_path(PROTON_FALLBACK_INCLUDE_DIR proton/proactor.h
        HINTS ${PROTON_VALID_INCLUDE_DIRS} /opt/homebrew/include /usr/local/include /usr/include)
    if(PROTON_FALLBACK_INCLUDE_DIR)
        list(APPEND PROTON_VALID_INCLUDE_DIRS "${PROTON_FALLBACK_INCLUDE_DIR}")
    endif()
    list(REMOVE_DUPLICATES PROTON_VALID_INCLUDE_DIRS)
    if(PROTON_LINK_LIBRARIES)
        set(PROTON_LINK_TARGETS ${PROTON_LINK_LIBRARIES})
    else()
        set(PROTON_LINK_TARGETS ${PROTON_LIBRARIES})
    endif()
else()
    find_package(Proton REQUIRED COMPONENTS Core Proactor)
    set(PROTON_VALID_INCLUDE_DIRS "")
    set(PROTON_LINK_TARGETS Proton::proactor Proton::core)
endif()
pkg_check_modules(CURL REQUIRED IMPORTED_TARGET libcurl)

find_path(PAHO_MQTT_INCLUDE_DIR MQTTClient.h
    HINTS /opt/homebrew/include /usr/local/include /usr/include)
find_library(PAHO_MQTT_LIB NAMES paho-mqtt3c
    HINTS /opt/homebrew/lib /usr/local/lib /usr/lib)

if(NOT PAHO_MQTT_INCLUDE_DIR OR NOT PAHO_MQTT_LIB)
    message(FATAL_ERROR "libpaho-mqtt3c / MQTTClient.h not found")
endif()

add_executable(rustmq_compat_cpp
    main.cpp
    test_amqp091.cpp
    test_amqp10.cpp
    test_mqtt.cpp
    test_stomp.cpp
    test_management.cpp
)
target_compile_options(rustmq_compat_cpp PRIVATE -Wall -Wextra)
target_include_directories(rustmq_compat_cpp PRIVATE
    ${PAHO_MQTT_INCLUDE_DIR}
    ${PROTON_VALID_INCLUDE_DIRS}
)
target_link_libraries(rustmq_compat_cpp PRIVATE
    PkgConfig::RABBITMQ
    ${PROTON_LINK_TARGETS}
    PkgConfig::CURL
    ${PAHO_MQTT_LIB}
)
