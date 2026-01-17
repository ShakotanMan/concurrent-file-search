CC=g++
CFLAGS=--std=c++17 -pthread

all: search 

search: src/main.cpp src/channel.h
	mkdir -p bin 
	${CC} ${CFLAGS} -o bin/search src/main.cpp

documentation:
	doxygen Doxyfile

clean:
	rm -rf bin
	rm -rf html 
	rm -rf latex 