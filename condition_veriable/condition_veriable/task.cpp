#include <iostream>
#include <thread>
#include <condition_variable>
#include <mutex>
#include <fstream>
#include <string>
using namespace std;

std::mutex mtx;
std::condition_variable cv;

int* buffer = nullptr;
int data_size = 0;
int written_count = 0;
int read_count = 0;
bool finished = false;

void producer(const std::string& filename) {
	std::ifstream in_count(filename);
	if (!in_count) {
		cout << "Failed to open file: " << filename << endl;
		std::lock_guard<std::mutex> lock(mtx);
		finished = true;
		cv.notify_all();
		return;
	}
	int tmp;
	int count = 0;
	while(in_count >> tmp) {
		count++;
	}
	in_count.close();
	
	if (data_size > 0) {
		int* buffer = new int[data_size];
		data_size = count;
	}

	std::ifstream in(filename);
	int index = 0;
	while (in >> tmp) 
	{
		std::lock_guard<std::mutex> lock(mtx);
		if (index < data_size) 
		{
			buffer[index] = tmp;
			written_count++;
			index++;
		}
		cv.notify_all();
	}
	in.close();

	std::lock_guard<std::mutex> lock(mtx);
	finished = true;
}
void consumer() {
	while (true) {
		std::unique_lock<std::mutex> lock(mtx);
		cv.wait(lock, []
			{
				return written_count > read_count || finished;
			});
		if (read_count < written_count) {
			cout << buffer[read_count] << endl;
			read_count++;
		}
		else if (finished) {
			break;
		}
		if (read_count > written_count) {
			int value = buffer[read_count];
			read_count++;
			mtx.unlock();
			int square = value * value;
			cout << "Number: " << value << endl;
			cout << "Square: " << square << endl;
		}
		else if (finished) {
			break;
		}
	}
}
int main() {
    std::string filename = "input.txt";
	std::thread prod(producer, filename);
	std::thread cons(consumer);
	prod.join();
	cons.join();
	delete[] buffer;
	return 0;

}