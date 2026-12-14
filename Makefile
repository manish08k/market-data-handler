CXX      ?= c++
UNAME    := $(shell uname -s)
CXXFLAGS ?= -std=c++20 -O3 -DNDEBUG -Wall -Wextra -Wno-misleading-indentation
MARCH    ?= -march=native
ifeq ($(UNAME),Linux)
  CXXFLAGS += $(MARCH)
  UDP      := -DFH_WITH_UDP
  ALL      := gen_itch fh mold_send test
else
  UDP      :=
  ALL      := gen_itch fh test        # macOS: file replay only (UDP mode needs Linux recvmmsg)
endif
all: $(ALL)
gen_itch: src/gen_itch.cpp src/util.hpp
	$(CXX) $(CXXFLAGS) -o $@ $<
fh: src/fh.cpp src/*.hpp
	$(CXX) $(CXXFLAGS) $(UDP) -o $@ $< -pthread
mold_send: src/mold_send.cpp src/*.hpp
	$(CXX) $(CXXFLAGS) -o $@ $<
test: src/test.cpp src/*.hpp
	$(CXX) -std=c++20 -O1 -g -fsanitize=address,undefined -Wno-misleading-indentation -o $@ $<
test_tsan: src/test.cpp src/*.hpp
	$(CXX) -std=c++20 -O1 -g -fsanitize=thread -Wno-misleading-indentation -o $@ $< -pthread
clean:
	rm -f gen_itch fh test mold_send test_tsan
