


def simple_generator():
    yield 1
    yield 2
    yield 3

if __name__ == '__main__':
    gen = simple_generator()  # 返回一个生成器对象
    print(next(gen))  # 输出: 1
    print(next(gen))  # 输出: 2
    print(next(gen))  # 输出: 3