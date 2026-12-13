cmake_minimum_required(VERSION 3.20)
project(rustmq_compat_cpp LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(PkgConfig REQUIRED)
pkg_check_modules(RABBITMQ REQUIRED IMPORTED_TARGET librabbitmq)
pkg_check_modules(PROTON IMPORTED_TARGET libqpid-proton-proactor libqpid-proton-core)
if(PROTON_FOUND)
    set(PROTON_LINK_TARGETS PkgConfig::PROTON)
else()
    find_package(Proton REQUIRED COMPONENTS Core Proactor)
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
target_include_directories(rustmq_compat_cpp PRIVATE ${PAHO_MQTT_INCLUDE_DIR})
target_link_libraries(rustmq_compat_cpp PRIVATE
    PkgConfig::RABBITMQ
    ${PROTON_LINK_TARGETS}
    PkgConfig::CURL
    ${PAHO_MQTT_LIB}
)
