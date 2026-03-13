class School:
    def __init__(self):
        print("xx")
        self.__action_functions = {
            "init": self.fun1,
            "shutdown": self.fun2
        }

    def fun1(self):
        print("this is fun1")

    def fun2(self):
        print("this is fun2")

if __name__ == "__main__":
    school = School()
