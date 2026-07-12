import time

print("hello world on kubernetes..")
print(123)
start_time = time.time()
while time.time() - start_time < 120:
    print('hello - ' + str(time.time()))
    time.sleep(1)


