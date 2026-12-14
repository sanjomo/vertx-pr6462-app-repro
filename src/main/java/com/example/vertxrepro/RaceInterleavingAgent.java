package com.example.vertxrepro;

import net.bytebuddy.agent.ByteBuddyAgent;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.Label;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.security.ProtectionDomain;

/**
 * Installs a lightweight in-JVM transformer on {@code OutboundMessageQueue.add(Object)}
 * so an application worker thread can pause deterministically right after reading
 * {@code eventuallyClosed == false} (line 85) and before {@code mqp.add(message)} (line 89).
 *
 * <p>When no hook is installed via {@link #setBeforeOffLoopEnqueueHook(Runnable)}, the probe
 * is a single volatile null-check with no behavioral effect.
 */
public final class RaceInterleavingAgent {

  private static final String TARGET_INTERNAL = "io/vertx/core/internal/concurrent/OutboundMessageQueue";
  private static final String TARGET_CLASS = "io.vertx.core.internal.concurrent.OutboundMessageQueue";
  private static final String SELF_INTERNAL = RaceInterleavingAgent.class.getName().replace('.', '/');

  private static volatile boolean installed;
  private static volatile boolean transformed;
  private static volatile Runnable beforeOffLoopEnqueueHook;

  private RaceInterleavingAgent() {
  }

  public static synchronized void install() {
    if (installed) {
      return;
    }
    Instrumentation inst = ByteBuddyAgent.install();
    inst.addTransformer(new ClassFileTransformer() {
      @Override
      public byte[] transform(
        Module module,
        ClassLoader loader,
        String className,
        Class<?> classBeingRedefined,
        ProtectionDomain protectionDomain,
        byte[] classfileBuffer
      ) {
        if (!TARGET_INTERNAL.equals(className)) {
          return null;
        }
        byte[] instrumented = injectBeforeOffLoopEnqueue(classfileBuffer);
        transformed = true;
        return instrumented;
      }
    }, true);

    for (Class<?> loaded : inst.getAllLoadedClasses()) {
      if (TARGET_CLASS.equals(loaded.getName()) && inst.isModifiableClass(loaded)) {
        try {
          inst.retransformClasses(loaded);
        } catch (Exception e) {
          throw new IllegalStateException("Failed to retransform " + TARGET_CLASS, e);
        }
      }
    }
    installed = true;
  }

  public static boolean isTransformed() {
    return transformed;
  }

  public static void setBeforeOffLoopEnqueueHook(Runnable hook) {
    beforeOffLoopEnqueueHook = hook;
  }

  public static void clearHook() {
    beforeOffLoopEnqueueHook = null;
  }

  public static void beforeOffLoopEnqueue() {
    Runnable hook = beforeOffLoopEnqueueHook;
    if (hook != null) {
      hook.run();
    }
  }

  private static byte[] injectBeforeOffLoopEnqueue(byte[] classBytes) {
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
              super.visitMethodInsn(Opcodes.INVOKESTATIC, SELF_INTERNAL, "beforeOffLoopEnqueue", "()V", false);
              injected[0] = true;
            }
          }

          @Override
          public void visitFieldInsn(int opcode, String owner, String fieldName, String fieldDesc) {
            maybeInject();
            super.visitFieldInsn(opcode, owner, fieldName, fieldDesc);
            if (opcode == Opcodes.GETFIELD
              && TARGET_INTERNAL.equals(owner)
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
      throw new IllegalStateException("Failed to inject probe into OutboundMessageQueue.add(Object)");
    }
    return writer.toByteArray();
  }
}
