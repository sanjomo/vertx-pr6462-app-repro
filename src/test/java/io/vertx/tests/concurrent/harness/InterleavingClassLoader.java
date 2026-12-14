package io.vertx.tests.concurrent.harness;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.Label;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;

/**
 * Child-first test {@link ClassLoader} that loads {@code io.vertx.core.*} and scenario classes
 * in isolation while injecting a single {@link InterleavingProbe#beforeOffLoopEnqueue()} call
 * into {@code OutboundMessageQueue.add(Object)} between the {@code eventuallyClosed} check
 * (line 85) and {@code mqp.add(message)} (line 89).
 *
 * <p>Upstream source files remain byte-for-byte unmodified on disk; instrumentation occurs only
 * in memory for deterministic interleaving tests.
 */
public final class InterleavingClassLoader extends ClassLoader {

  private static final String OUTBOUND_MESSAGE_QUEUE = "io.vertx.core.internal.concurrent.OutboundMessageQueue";
  private static final String PROBE_INTERNAL = "io/vertx/tests/concurrent/harness/InterleavingProbe";

  private boolean instrumentedQueueClass;

  public InterleavingClassLoader(ClassLoader parent) {
    super(parent);
  }

  public static VerificationMetrics runScenario(String scenarioClassName, String methodName, Class<?>[] paramTypes, Object... args) {
    InterleavingClassLoader loader = new InterleavingClassLoader(InterleavingClassLoader.class.getClassLoader());
    try {
      Class<?> scenarioClass = Class.forName(scenarioClassName, true, loader);
      Method method = scenarioClass.getMethod(methodName, paramTypes);
      VerificationMetrics result = (VerificationMetrics) method.invoke(null, args);
      if (!loader.instrumentedQueueClass) {
        throw new IllegalStateException("Expected OutboundMessageQueue to be loaded and instrumented");
      }
      return result;
    } catch (ReflectiveOperationException e) {
      Throwable cause = e.getCause() != null ? e.getCause() : e;
      if (cause instanceof RuntimeException runtime) {
        throw runtime;
      }
      throw new RuntimeException("Failed to execute isolated scenario " + scenarioClassName + "#" + methodName, cause);
    }
  }

  @Override
  protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
    synchronized (getClassLoadingLock(name)) {
      Class<?> loaded = findLoadedClass(name);
      if (loaded != null) {
        if (resolve) {
          resolveClass(loaded);
        }
        return loaded;
      }

      if (shouldLoadIsolated(name)) {
        Class<?> defined = findIsolatedClass(name);
        if (resolve) {
          resolveClass(defined);
        }
        return defined;
      }

      return super.loadClass(name, resolve);
    }
  }

  private static boolean shouldLoadIsolated(String name) {
    if (name.equals(InterleavingProbe.class.getName()) || name.equals(VerificationMetrics.class.getName())) {
      return false;
    }
    return name.startsWith("io.vertx.core.") || name.startsWith("io.vertx.tests.concurrent.harness.");
  }

  private Class<?> findIsolatedClass(String name) throws ClassNotFoundException {
    String resource = name.replace('.', '/') + ".class";
    byte[] bytecode;
    try (InputStream in = getParent().getResourceAsStream(resource)) {
      if (in == null) {
        throw new ClassNotFoundException(name);
      }
      bytecode = in.readAllBytes();
    } catch (IOException e) {
      throw new ClassNotFoundException(name, e);
    }

    if (name.equals(OUTBOUND_MESSAGE_QUEUE)) {
      bytecode = instrumentOutboundMessageQueue(bytecode);
      instrumentedQueueClass = true;
    }

    return defineClass(name, bytecode, 0, bytecode.length);
  }

  private static byte[] instrumentOutboundMessageQueue(byte[] classBytes) {
    ClassReader reader = new ClassReader(classBytes);
    ClassWriter writer = new ClassWriter(0);
    boolean[] injected = new boolean[1];

    ClassVisitor visitor = new ClassVisitor(Opcodes.ASM9, writer) {
      @Override
      public MethodVisitor visitMethod(int access, String name, String descriptor, String signature, String[] exceptions) {
        MethodVisitor mv = super.visitMethod(access, name, descriptor, signature, exceptions);
        if (!"add".equals(name) || !"(Ljava/lang/Object;)Z".equals(descriptor)) {
          return mv;
        }
        return new MethodVisitor(Opcodes.ASM9, mv) {
          private boolean sawEventuallyClosedGet;
          private Label offLoopEnqueueLabel;
          private boolean injectBeforeNextInsn;

          private void maybeInject() {
            if (injectBeforeNextInsn) {
              injectBeforeNextInsn = false;
              super.visitMethodInsn(Opcodes.INVOKESTATIC, PROBE_INTERNAL, "beforeOffLoopEnqueue", "()V", false);
              injected[0] = true;
            }
          }

          @Override
          public void visitFieldInsn(int opcode, String owner, String fieldName, String fieldDesc) {
            maybeInject();
            super.visitFieldInsn(opcode, owner, fieldName, fieldDesc);
            if (opcode == Opcodes.GETFIELD
              && "io/vertx/core/internal/concurrent/OutboundMessageQueue".equals(owner)
              && "eventuallyClosed".equals(fieldName)
              && "Z".equals(fieldDesc)) {
              sawEventuallyClosedGet = true;
            }
          }

          @Override
          public void visitJumpInsn(int opcode, Label label) {
            maybeInject();
            super.visitJumpInsn(opcode, label);
            if (sawEventuallyClosedGet && opcode == Opcodes.IFEQ && offLoopEnqueueLabel == null) {
              offLoopEnqueueLabel = label;
              sawEventuallyClosedGet = false;
            }
          }

          @Override
          public void visitLabel(Label label) {
            super.visitLabel(label);
            if (label == offLoopEnqueueLabel) {
              offLoopEnqueueLabel = null;
              injectBeforeNextInsn = true;
            }
          }

          @Override
          public void visitVarInsn(int opcode, int varIndex) {
            maybeInject();
            super.visitVarInsn(opcode, varIndex);
          }

          @Override
          public void visitInsn(int opcode) {
            maybeInject();
            super.visitInsn(opcode);
          }

          @Override
          public void visitMethodInsn(int opcode, String owner, String mName, String desc, boolean isInterface) {
            maybeInject();
            super.visitMethodInsn(opcode, owner, mName, desc, isInterface);
          }
        };
      }
    };

    reader.accept(visitor, 0);
    if (!injected[0]) {
      throw new IllegalStateException("Failed to locate eventuallyClosed branch in OutboundMessageQueue.add(Object)");
    }
    return writer.toByteArray();
  }
}
