package com.framework.utils

import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable

/**
 * 进度条工具类
 * 提供可视化的任务进度显示功能
 */
class ProgressBar(val totalSteps: Int, val title: String = "Processing", val barWidth: Int = 50) {
  
  private val currentStep = new AtomicInteger(0)
  private val stepNames = mutable.Map[Int, String]()
  private val startTime = System.currentTimeMillis()
  
  // 颜色常量
  private val RESET = "\u001B[0m"
  private val GREEN = "\u001B[32m"
  private val BLUE = "\u001B[34m"
  private val CYAN = "\u001B[36m"
  private val WHITE = "\u001B[37m"
  
  /**
   * 更新进度
   */
  def update(step: Int, stepName: String = ""): Unit = {
    currentStep.set(step)
    if (stepName.nonEmpty) {
      stepNames(step) = stepName
    }
    printProgress()
  }
  
  /**
   * 前进一步
   */
  def next(stepName: String = ""): Unit = {
    val nextStep = currentStep.incrementAndGet()
    if (stepName.nonEmpty) {
      stepNames(nextStep) = stepName
    }
    printProgress()
  }
  
  /**
   * 完成
   */
  def complete(message: String = "完成"): Unit = {
    currentStep.set(totalSteps)
    stepNames(totalSteps) = message
    printProgress()
    println() // 换行
  }
  
  /**
   * 失败
   */
  def fail(message: String = "失败"): Unit = {
    val current = currentStep.get()
    stepNames(current) = s"失败: $message"
    printProgress()
    println() // 换行
  }
  
  /**
   * 打印进度条
   */
  private def printProgress(): Unit = {
    val current = currentStep.get()
    val percentage = if (totalSteps > 0) (current.toDouble / totalSteps * 100).toInt else 0
    val filled = (barWidth.toDouble * current / totalSteps).toInt
    val empty = barWidth - filled
    
    val bar = s"$GREEN${"#" * filled}${WHITE}${"-" * empty}$RESET"
    val percentageStr = f"$percentage%3d%%"
    val stepInfo = stepNames.getOrElse(current, "")
    
    // 计算预估剩余时间
    val elapsed = System.currentTimeMillis() - startTime
    val estimatedTotal = if (current > 0) elapsed * totalSteps / current else 0
    val remaining = if (estimatedTotal > elapsed) estimatedTotal - elapsed else 0
    val remainingStr = formatTime(remaining)
    
    print(s"\r$CYAN[$bar] $percentageStr$RESET $stepInfo")
    if (remaining > 0 && current < totalSteps) {
      print(s" ${WHITE}(剩余: $remainingStr)$RESET")
    }
  }
  
  /**
   * 格式化时间
   */
  private def formatTime(millis: Long): String = {
    val seconds = millis / 1000
    val minutes = seconds / 60
    val hours = minutes / 60
    
    if (hours > 0) {
      f"${hours}h ${minutes % 60}m"
    } else if (minutes > 0) {
      f"${minutes}m ${seconds % 60}s"
    } else {
      f"${seconds}s"
    }
  }
}

/**
 * 进度条伴生对象
 */
object ProgressBar {
  
  /**
   * 创建并使用进度条执行任务列表
   */
  def withProgress[T](tasks: List[(String, () => T)]): List[T] = {
    val progress = new ProgressBar(tasks.length)
    val results = mutable.ListBuffer[T]()
    
    tasks.zipWithIndex.foreach { case ((taskName, task), index) =>
      progress.update(index, s"正在执行: $taskName")
      try {
        val result = task()
        results += result
        progress.next(s"完成: $taskName")
      } catch {
        case ex: Throwable =>
          LoggerUtil.error("ProgressBar", taskName, s"任务执行失败", ex)
          progress.next(s"失败: $taskName")
          throw ex
      }
    }
    
    progress.complete("所有任务完成")
    results.toList
  }
  
  /**
   * 简单的步骤执行器
   */
  def executeSteps(steps: (String, () => Unit)*): Unit = {
    val progress = new ProgressBar(steps.length)
    
    steps.zipWithIndex.foreach { case ((stepName, step), index) =>
      progress.update(index, s"执行: $stepName")
      try {
        step()
        progress.next(s"完成: $stepName")
      } catch {
        case ex: Throwable =>
          LoggerUtil.error("ProgressBar", stepName, "步骤执行失败", ex)
          progress.update(index + 1, s"失败: $stepName")
          throw ex
      }
    }
    
    progress.complete("所有步骤完成")
  }
}

/**
 * 模块级进度跟踪器
 */
class ModuleProgressTracker {
  
  private val modules = mutable.Map[String, (Int, Int)]() // (current, total)
  private val moduleStartTimes = mutable.Map[String, Long]()
  
  /**
   * 开始模块
   */
  def startModule(module: String, totalSteps: Int): Unit = {
    modules(module) = (0, totalSteps)
    moduleStartTimes(module) = System.currentTimeMillis()
    LoggerUtil.moduleStart(module)
  }
  
  /**
   * 更新模块进度
   */
  def updateModule(module: String, currentStep: Int, stepName: String = ""): Unit = {
    modules.get(module) match {
      case Some((_, total)) =>
        modules(module) = (currentStep, total)
        val percentage = if (total > 0) (currentStep.toDouble / total * 100).toInt else 0
        val message = if (stepName.nonEmpty) s"$stepName ($percentage%)" else s"$percentage%"
        LoggerUtil.info(module, "Progress", message)
      case None =>
        LoggerUtil.warn("ModuleProgressTracker", "UpdateModule", s"未找到模块: $module")
    }
  }
  
  /**
   * 完成模块
   */
  def completeModule(module: String): Unit = {
    modules.get(module) match {
      case Some((_, total)) =>
        modules(module) = (total, total)
        val startTime = moduleStartTimes.getOrElse(module, System.currentTimeMillis())
        val duration = System.currentTimeMillis() - startTime
        LoggerUtil.moduleEnd(module, duration)
      case None =>
        LoggerUtil.warn("ModuleProgressTracker", "CompleteModule", s"未找到模块: $module")
    }
  }
  
  /**
   * 获取整体进度
   */
  def getOverallProgress: (Int, Int) = {
    val totalCompleted = modules.values.map(_._1).sum
    val totalSteps = modules.values.map(_._2).sum
    (totalCompleted, totalSteps)
  }
  
  /**
   * 打印进度摘要
   */
  def printSummary(): Unit = {
    LoggerUtil.separator("模块进度摘要")
    
    modules.foreach { case (module, (current, total)) =>
      val percentage = if (total > 0) (current.toDouble / total * 100).toInt else 0
      val status = if (current >= total) "✓" else "○"
      LoggerUtil.info("Summary", module, f"$status $percentage%3d%% ($current/$total)")
    }
    
    val (totalCompleted, totalSteps) = getOverallProgress
    val overallPercentage = if (totalSteps > 0) (totalCompleted.toDouble / totalSteps * 100).toInt else 0
    
    LoggerUtil.separator()
    LoggerUtil.info("Summary", "Overall", f"总体进度: $overallPercentage%3d%% ($totalCompleted/$totalSteps)")
  }
}

/**
 * 任务进度跟踪器
 */
class TaskTracker(taskName: String) {
  
  private val startTime = System.currentTimeMillis()
  private var phases: List[(String, Long)] = List.empty
  var currentPhase: Option[String] = None
  private var phaseStartTime: Long = startTime
  
  /**
   * 开始新阶段
   */
  def startPhase(phaseName: String): Unit = {
    endCurrentPhase()
    currentPhase = Some(phaseName)
    phaseStartTime = System.currentTimeMillis()
    LoggerUtil.info("TaskTracker", phaseName, s"[$taskName] 开始阶段: $phaseName")
  }
  
  /**
   * 结束当前阶段
   */
  private def endCurrentPhase(): Unit = {
    currentPhase.foreach { phase =>
      val duration = System.currentTimeMillis() - phaseStartTime
      phases = phases :+ (phase, duration)
      LoggerUtil.info("TaskTracker", phase, s"[$taskName] 阶段完成: $phase，用时: ${duration}ms")
    }
  }
  
  /**
   * 完成任务并打印总结
   */
  def complete(): Unit = {
    endCurrentPhase()
    val totalTime = System.currentTimeMillis() - startTime
    
    LoggerUtil.separator(s"$taskName 执行总结")
    phases.foreach { case (phase, duration) =>
      val percentage = (duration.toDouble / totalTime * 100).toInt
      LoggerUtil.info("TaskTracker", "Summary", f"$phase%-20s: ${duration}ms (${percentage}%%)")
    }
    LoggerUtil.info("TaskTracker", "Summary", s"总用时: ${totalTime}ms")
    LoggerUtil.separator()
  }
  
  /**
   * 任务失败处理
   */
  def fail(reason: String): Unit = {
    endCurrentPhase()
    val totalTime = System.currentTimeMillis() - startTime
    LoggerUtil.error("TaskTracker", "Fail", s"[$taskName] 任务失败: $reason，已用时: ${totalTime}ms")
  }
}